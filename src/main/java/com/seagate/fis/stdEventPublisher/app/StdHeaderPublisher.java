package com.seagate.fis.stdEventPublisher.app;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.sql.SQLException;
// import java.sql.SQLOutput;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.seagate.fis.stdEventPublisher.AppConfig;
import com.seagate.fis.stdEventPublisher.ExtractTask;
import com.seagate.fis.stdEventPublisher.ExtractorService;
import com.seagate.fis.stdEventPublisher.KafkaPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.seagate.fis.ext.*;

/**
 * The MainApp class serves as the entry point for the application. It is responsible for
 * initializing the application configuration, setting up the executor service, and managing
 * the main processing loop.
 *
 * <p>The class polls the extraction queue with backoff, submits records to a bounded executor
 * for processing, publishes the processed data to a Kafka topic, and sends record statuses
 * back to the queue after each batch.</p>
 *
 * <p>It also coordinates application shutdown, ensuring that the executor, extractor,
 * producer, and other application resources are closed gracefully.</p>
 *
 *
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class StdHeaderPublisher {
    /**
     * Logger instance for logging MainApp-related information.
     */
    private static final Logger log = LoggerFactory.getLogger(StdHeaderPublisher.class);

    /**
     * The main entry point of the application. It initializes and starts the application.
     *
     * @param args Command-line arguments (not used).
     */
    public static void main(String[] args) {

/*        String configPath = System.getProperty("user.dir") + System.getProperty("file.separator") + "application.properties";
        //System.out.println("######################################### Loading configuration from: " + configPath);

        AppConfig config;
        try (InputStream inputStream = new FileInputStream(configPath)) {
            config = new AppConfig(inputStream);
        } catch ( IOException e) {
            log.error("Failed to load configuration file from root directory: ", e);
            throw new RuntimeException(e);
        }*/

        new StdHeaderPublisher().run();
    }

    /**
     * Runs the main application logic, including initializing configuration, setting up
     * the executor service, and managing the main processing loop for extracting and
     * publishing data.
     */
    private void run() {

        AppConfig config = loadConfiguration();

        logStartupInfo();


        int threads = config.getIntOrDefault("executor.threads", 8);
        int queueCap = config.getIntOrDefault("executor.queue.capacity", 256);
        int batchSize = config.getIntOrDefault("queue.batch.size", 100);
        long initialDelay = config.getLongOrDefault("poll.initialDelay.millis", 250);
        long maxDelay = config.getLongOrDefault("poll.maxDelay.millis", 15_000);
        double jitterRatio = Double.parseDouble(config.getOrDefault("poll.jitter.ratio", "0.2"));
        boolean resetAfterSuccess = config.getBoolOrDefault("poll.idle.resetAfterSuccess", true);

        String topic = config.get("kafka.topic");
        boolean awaitSend = config.getBoolOrDefault("kafka.await.send", true);
        long awaitTimeout = config.getLongOrDefault("kafka.await.timeout.millis", 30000);

        ExecutorService executorService = buildExecutor(threads, queueCap);

        AtomicBoolean running = new AtomicBoolean(true);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown signal received. Closing resources...");
            running.set(false);
            shutdownExecutor(executorService);
        }, "shutdown-hook"));

        try (ExtractorService extractor = new ExtractorService(config);
             KafkaPublisher publisher = new KafkaPublisher(config.asKafkaProps(), awaitSend, awaitTimeout)) {
            log.info("KafkaPublisher initialized");
            long delay = initialDelay;
            Random rnd = new Random();

            while (running.get()) {

                List<QueueRecord> batch;

                try {
                    batch = extractor.getBatch(batchSize);
                } catch (SQLException e) {
                    log.error("getQueueRecords failed: {}", e.toString(), e);
                    delay = Math.min(maxDelay, delay * 2);
                    sleepWithJitter(delay, jitterRatio, rnd);
                    continue;
                }

                if (batch.isEmpty()) {
                    delay = Math.min(maxDelay, delay * 2);
                    log.debug("No records available. Backing off for ~{} ms", delay);
                    sleepWithJitter(delay, jitterRatio, rnd);
                    continue;
                }

                /**
                 * The resetAfterSuccess variable in the MainApp class determines whether the delay between
                 * polling attempts should be reset to the initial delay after a successful batch processing.
                 * If resetAfterSuccess is true, the delay is reset to the initialDelay after successfully
                 * processing a batch of records. This ensures that the application resumes polling at the
                 * fastest rate after a success. If it is false, the delay continues to increase
                 * (up to maxDelay) even after successful processing, which can be useful in scenarios where
                 * you want to maintain a slower polling rate regardless of success.
                 */
                if (resetAfterSuccess) delay = initialDelay;

                log.info("Fetched {} records", batch.size());

                // Map<Future, QueueRecord> to avoid index misalignment when records are skipped.
                // Using a map instead of parallel index-based lists ensures each future is correctly
                // correlated with its QueueRecord, even when some records are skipped below.
                Map<Future<Boolean>, QueueRecord> futureToRecord = new HashMap<>();

                // preErrorRecords: Records returned from getBatch() that already have statusError.
                // These represent permanently-failed records from a previous extraction attempt.
                // They are collected here (not submitted as tasks) so they can be passed to
                // updateProcessed() at the end of the batch, allowing the queue to clean them up
                // and stop returning them on future poll cycles.
                List<QueueRecord> preErrorRecords = new ArrayList<>();

                for (QueueRecord record : batch) {

                    // Skip records that already arrived with error status from the DB query.
                    // They are collected separately so they are still passed to updateProcessed.
                    if (record.getStatus() == QueueRecord.statusError) {
                        log.info("QueueRecord Error found (from DB), record status = {} - Error Message: {}",
                                record.getStatus(), record.getErrMsg());
                        preErrorRecords.add(record);
                        continue;
                    }

                    Callable<Boolean> task = new ExtractTask(extractor, publisher, topic, record);

                    try {
                        Future<Boolean> f = executorService.submit(task);
                        futureToRecord.put(f, record);

                    } catch (Exception e) {
                        log.warn("Task submission rejected. Running in caller thread. err={}", e.toString());
                        // Backpressure via CallerRunsPolicy equivalent
                        try {
                            boolean ok = task.call();
                            futureToRecord.put(new CompletedFuture(ok), record);
                        } catch (Exception ex) {
                            log.error("Synchronous task execution failed: {}", ex.toString(), ex);
                            // Still track the record so it is passed to updateProcessed with error status
                            futureToRecord.put(new CompletedFuture(false), record);
                        }
                    }
                }

                // Gather results — use the map to correctly correlate futures with their records
                List<QueueRecord> successes = new ArrayList<>();
                List<QueueRecord> failures = new ArrayList<>();
                for (Map.Entry<Future<Boolean>, QueueRecord> entry : futureToRecord.entrySet()) {
                    Future<Boolean> f = entry.getKey();
                    QueueRecord rec = entry.getValue();
                    try {
                        Boolean ok = f.get();
                        if (Boolean.TRUE.equals(ok)) {
                            successes.add(rec);
                        } else {
                            failures.add(rec);
                            log.debug("Record failed processing — status={}, errMsg={}",
                                    rec.getStatus(), safeErrMsg(rec));
                        }
                    } catch (Exception e) {
                        log.error("Task future failed for record — status={}, errMsg={}; cause={}",
                                rec.getStatus(), safeErrMsg(rec), e.toString(), e);
                        failures.add(rec);
                    }
                }

                // Build the full list of records to update: successes + failures + pre-error records.
                // This ensures every fetched record has its (correct) status persisted.
                List<QueueRecord> allToUpdate = new ArrayList<>(batch.size());
                allToUpdate.addAll(successes);
                allToUpdate.addAll(failures);
                allToUpdate.addAll(preErrorRecords);

                // Update all records with their proper statuses
                extractor.updateProcessed(allToUpdate);

                int okCount = successes.size();
                int errCount = failures.size() + preErrorRecords.size();
                log.info("Batch done: fetched={}, published_ok={}, published_err={}, pre_error={}, kafka_ok_total={}, kafka_err_total={}",
                        batch.size(), okCount, errCount, preErrorRecords.size(),
                        publisher.getSuccessCount(), publisher.getErrorCount());

                log.info("Batch done: fetched={}, published_ok={}, published_err={}, kafka_ok_total={}, kafka_err_total={}",
                        batch.size(), okCount, (batch.size() - okCount),
                        publisher.getSuccessCount(), publisher.getErrorCount());
            }

            log.info("Main loop exiting.");

        } catch (Exception e) {
            log.error("Fatal error: {}", e.toString(), e);
        } finally {
            shutdownExecutor(executorService);
        }
    }

    /**
     * Builds and configures an `ExecutorService` with a fixed thread pool and a bounded queue.
     *
     * @param threads  The number of threads in the thread pool.
     * @param queueCap The capacity of the task queue.
     * @return A configured `ExecutorService` instance.
     */
    private ExecutorService buildExecutor(int threads, int queueCap) {

        ArrayBlockingQueue<Runnable> queue = new ArrayBlockingQueue<>(queueCap);

        ThreadFactory tf = r -> {
            Thread t = new Thread(r, "extract-worker-" + THREAD_ID.nextId());
            t.setDaemon(false);
            t.setUncaughtExceptionHandler((thr, ex) ->
                    log.error("Uncaught exception in {}: {}", thr.getName(), ex.toString(), ex));
            return t;
        };

        ThreadPoolExecutor exec = new ThreadPoolExecutor(
                threads, threads,
                30, TimeUnit.SECONDS,
                queue,
                tf,
                new ThreadPoolExecutor.CallerRunsPolicy() // backpressure
        );
        exec.prestartAllCoreThreads();
        return exec;
    }

    /**
     * Shuts down the provided `ExecutorService` gracefully, waiting for tasks to complete.
     * If the shutdown times out, it forces termination.
     *
     * @param exec The `ExecutorService` to shut down.
     */
    private void shutdownExecutor(ExecutorService exec) {
        if (exec == null) return;
        exec.shutdown();
        try {
            if (!exec.awaitTermination(30, TimeUnit.SECONDS)) {
                exec.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            exec.shutdownNow();
        }
    }

    /**
     * Sleeps for a specified base delay with added jitter to introduce randomness.
     *
     * @param baseDelayMs The base delay in milliseconds.
     * @param jitterRatio The ratio of jitter to apply to the base delay.
     * @param rnd         A `Random` instance for generating jitter.
     */
    private void sleepWithJitter(long baseDelayMs, double jitterRatio, Random rnd) {
        long jitter = (long) (baseDelayMs * jitterRatio * (rnd.nextDouble() * 2 - 1)); // [-ratio, +ratio]
        long sleep = Math.max(0, baseDelayMs + jitter);
        try {
            Thread.sleep(sleep);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Wraps a completed extraction task's result in a {@link Future}.
     *
     * <p>When task submission fails, the polling loop executes the task on the
     * calling thread and collects its result alongside the executor's results.</p>
     *
     * @author Rolando Salangsang
     * @since 0.3.0
     */
    static class CompletedFuture implements Future<Boolean> {
        private final Boolean value;

        /**
         * Constructs a CompletedFuture with the specified value.
         *
         * @param v The value to be returned by this future.
         */
        CompletedFuture(Boolean v) { this.value = v; }

        public boolean cancel(boolean mayInterruptIfRunning) { return false; }
        public boolean isCancelled() { return false; }
        public boolean isDone() { return true; }
        public Boolean get() { return value; }
        public Boolean get(long timeout, java.util.concurrent.TimeUnit unit) { return value; }
    }

    /**
     * A thread-safe generator for unique thread IDs.
     */
    private static final ThreadIdGenerator THREAD_ID = new ThreadIdGenerator();

    /**
     * Generates sequential IDs for extraction worker threads.
     *
     * <p>The executor uses the synchronized counter to give each worker thread
     * a distinct name with the {@code extract-worker-} prefix.</p>
     *
     * @author Rolando Salangsang
     * @since 0.3.0
     */
    static class ThreadIdGenerator {
        private int id = 0;
        synchronized String nextId() { return String.valueOf(++id); }
    }

    private AppConfig loadConfiguration() {

        String configPath = System.getProperty("user.dir")
                + System.getProperty("file.separator")
                + "application.properties";

        log.info("Loading configuration from {}", configPath);

        try (InputStream inputStream = new FileInputStream(configPath)) {
            return new AppConfig(inputStream);
        } catch (IOException e) {
            log.error("Failed to load configuration file {}", configPath, e);
            throw new RuntimeException("Unable to load configuration", e);
        }
    }

    private void logStartupInfo() {

        Properties props = new Properties();

        try (InputStream is =
                     StdHeaderPublisher.class
                             .getClassLoader()
                             .getResourceAsStream("version.properties")) {

            if (is == null) {

                log.warn("version.properties not found");
                return;
            }

            props.load(is);

            log.info(
                    "Starting {} version {}",
                    props.getProperty("app.name", "StdHeaderPublisher"),
                    props.getProperty("app.version", "unknown"));

            log.info(
                    "Build Time {}",
                    props.getProperty("app.buildTime", "unknown"));

        } catch (IOException e) {

            log.warn("Unable to load version.properties", e);
        }
    }

    /**
     * Safely retrieves the error message from a QueueRecord using reflection.
     *
     * @param rec The queue record.
     * @return The error message, or an empty string if not available.
     */
    private static String safeErrMsg(QueueRecord rec) {
        try {
            var m = rec.getClass().getMethod("getErrMsg");
            Object v = m.invoke(rec);
            return v == null ? "" : v.toString();
        } catch (Exception ignore) {
            return "";
        }
    }

}

