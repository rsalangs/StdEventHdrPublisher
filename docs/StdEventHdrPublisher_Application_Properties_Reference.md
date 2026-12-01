<table><tr><td width="150"><strong>StdEventHdrPublisher</strong></td><td><h1>Application Properties Reference</h1></td></tr></table>

| Version | Date | Author | Notes |
| ------- | ---------- | ------ | --------------- |
| 1.1.0 | 2026-06-25 | TBD | Added logging rollover properties. |
| 1.0.0 | 2026-05-06 | TBD | Initial Release |

# Purpose

This document describes every active parameter in the root `application.properties` file for `StdEventHdrPublisher`, including what each parameter is used for, where it is consumed in the application, its code-level default value, and the currently configured value in the inspected file.

The application loads `application.properties` from the JVM working directory, not from `src/main/resources`, in the production startup path. In `StdHeaderPublisher.run()`, the file path is built from `System.getProperty("user.dir") + file.separator + "application.properties"` and passed into `new AppConfig(inputStream)`.

# Source Files

| Source | Usage |
| --- | --- |
| `application.properties` | Defines the active runtime values documented here. |
| `src/main/java/com/seagate/fis/stdEventPublisher/AppConfig.java` | Loads properties, trims string values, provides typed getters, and maps selected Kafka settings to Kafka producer property names. |
| `src/main/java/com/seagate/fis/stdEventPublisher/app/StdHeaderPublisher.java` | Reads polling, executor, Kafka topic, and send-wait settings. |
| `src/main/java/com/seagate/fis/stdEventPublisher/ExtractorService.java` | Reads database and extractor settings and applies them to `ExtractorFactory`. |
| `src/main/java/com/seagate/fis/stdEventPublisher/KafkaPublisher.java` | Creates the Kafka producer and applies application-level send waiting behavior. |
| `start` | Reads `logging.file.*` values from the root `application.properties` file and passes them to Log4j2 as JVM system properties. |
| `src/main/resources/log4j2.xml` | Uses the startup-provided `logging.file.*` system properties to configure file logging, rollover, compression, and retention. |
| `libs/DfaExtractor.jar` | Provides `ExtractorFactory`, `QueueManager`, `QueueRecord`, and `ExtractorWorker`; public API and bytecode inspection were used for extractor behavior notes. |

# Default Value Rules

The "Code default" column means the value the Java application uses when the key is missing from `application.properties`.

Required properties have no code default. If a required property is missing, `AppConfig.get()` throws `IllegalArgumentException`, which prevents successful startup or initialization.

Optional numeric properties are parsed with `Integer.parseInt()`, `Long.parseLong()`, or `Double.parseDouble()`. Invalid numeric text causes a runtime exception. The application does not apply explicit range validation beyond what the Java/Kafka constructors reject.

Optional boolean properties are parsed with `Boolean.parseBoolean()`. Only the case-insensitive value `true` becomes `true`; any other non-null value becomes `false`.

The code trims leading and trailing whitespace from property values before using them.

# Quick Reference

| Parameter | Required | Code default if omitted | Current configured value | Consumed by | Purpose |
| --- | --- | --- | --- | --- | --- |
| `db.url` | Yes | None | `jdbc:oracle:thin:@lcopidbol004.seagate.com:1521:lss` | `ExtractorService` | Oracle JDBC URL used by the external extractor library. |
| `db.user` | Yes | None | `lss` | `ExtractorService` | Oracle database username. |
| `db.password` | Yes | None | Set in file, redacted here | `ExtractorService` | Oracle database password passed to the extractor library. |
| `db.password.encrypted` | No | `false` | `false` | `ExtractorService` | Tells `ExtractorFactory.setDbPwd()` whether the password must be decrypted before use. |
| `extractor.unitType` | No | `DRV` | `DRV` | `ExtractorService`, `DfaExtractor.jar` | Unit type value placed into extracted event output as `UNIT_TYPE`. |
| `queue.batch.size` | No | `100` | `100` | `StdHeaderPublisher`, `QueueManager` | Maximum number of queue records requested per poll. |
| `poll.initialDelay.millis` | No | `250` | `250` | `StdHeaderPublisher` | Starting backoff delay used for idle/error polling. |
| `poll.maxDelay.millis` | No | `15000` | `15000` | `StdHeaderPublisher` | Maximum idle/error backoff delay. |
| `poll.jitter.ratio` | No | `0.2` | `0.2` | `StdHeaderPublisher` | Randomizes sleep time around the current backoff delay. |
| `poll.idle.resetAfterSuccess` | No | `true` | `true` | `StdHeaderPublisher` | Resets the backoff delay after a non-empty batch is fetched. |
| `logging.file.path` | No | `logs` | `logs` | `start`, `log4j2.xml` | Directory where the active application log and rolled archives are written. |
| `logging.file.name` | No | `application.log` | `application.log` | `start`, `log4j2.xml` | Active application log filename. |
| `logging.file.pattern` | No | `application-%d{yyyy-MM-dd}-%i.log.gz` | `application-%d{yyyy-MM-dd}-%i.log.gz` | `start`, `log4j2.xml` | Rolled archive filename pattern. |
| `logging.file.delete.glob` | No | `application-*.log*` | `application-*.log*` | `start`, `log4j2.xml` | Glob used to select rolled log files for cleanup. |
| `logging.file.max.size` | No | `50 MB` | `50 MB` | `start`, `log4j2.xml` | Maximum active log size before size-based rollover. |
| `logging.file.max.count` | No | `14` | `14` | `start`, `log4j2.xml` | Maximum retained rolled log file count. |
| `logging.file.max.age` | No | `P14D` | `P14D` | `start`, `log4j2.xml` | Maximum retained rolled log age using Log4j2 duration syntax. |
| `executor.threads` | No | `8` | `8` | `StdHeaderPublisher` | Number of worker threads used for extraction and publication tasks. |
| `executor.queue.capacity` | No | `256` | `256` | `StdHeaderPublisher` | Capacity of the bounded executor work queue. |
| `kafka.bootstrap.servers` | Yes | None | Six `lcopikafl*.seagate.com:29092` brokers | `AppConfig.asKafkaProps()` | Kafka broker bootstrap list. |
| `kafka.topic` | Yes | None | `STX_GFIT_SEATRACK_STD_HEADER_TOPIC` | `StdHeaderPublisher`, `ExtractTask` | Destination Kafka topic for standard header messages. |
| `kafka.client.id` | No | `dfa-extractor-producer` | `dfa-extractor-producer` | `AppConfig.asKafkaProps()` | Kafka producer client identifier. |
| `kafka.acks` | No | `all` | `all` | `AppConfig.asKafkaProps()` | Kafka producer acknowledgment requirement. |
| `kafka.compression.type` | No | `snappy` | `snappy` | `AppConfig.asKafkaProps()` | Kafka producer compression codec. |
| `kafka.linger.ms` | No | `20` | `20` | `AppConfig.asKafkaProps()` | Maximum wait time for producer-side batching. |
| `kafka.batch.size.bytes` | No | `131072` | `131072` | `AppConfig.asKafkaProps()` | Kafka producer batch size in bytes. |
| `kafka.max.in.flight` | No | `5` | `5` | `AppConfig.asKafkaProps()` | Maximum unacknowledged requests per broker connection. |
| `kafka.retries` | No | `10` | `10` | `AppConfig.asKafkaProps()` | Kafka producer retry count. |
| `kafka.delivery.timeout.ms` | No | `120000` | `120000` | `AppConfig.asKafkaProps()` | Overall Kafka send delivery timeout. |
| `kafka.await.send` | No | `true` | `true` | `StdHeaderPublisher`, `KafkaPublisher` | Whether application tasks block on the Kafka send `Future`. |
| `kafka.await.timeout.millis` | No | `30000` | `30000` | `StdHeaderPublisher`, `KafkaPublisher` | Maximum time each awaited Kafka send waits before failing. |

# Detailed Parameter Reference

## Database and Extractor Parameters

## `db.url`

`db.url` is the Oracle JDBC URL used by `ExtractorService` to configure the external `ExtractorFactory`.

`ExtractorService` calls:

```java
factory.setDbUrl(cfg.get("db.url"));
```

This property is required. There is no code default. If it is missing, `AppConfig.get("db.url")` throws `IllegalArgumentException`.

The current configured value is:

```properties
db.url=jdbc:oracle:thin:@lcopidbol004.seagate.com:1521:lss
```

The file also contains a commented alternate value for `sc.colo.seagate.com:1521:lss11g`. Because it is commented with `#`, Java `Properties.load()` ignores it.

Operationally, this URL determines which Oracle database supplies `kpub_queue` records and the LSS source rows used by the extractor. A bad host, port, service/SID, driver mismatch, or unreachable network path causes extractor initialization or queue polling failures.

## `db.user`

`db.user` is the Oracle username passed into `ExtractorFactory`.

`ExtractorService` calls:

```java
factory.setDbUser(cfg.get("db.user"));
```

This property is required. There is no code default. The current configured value is:

```properties
db.user=lss
```

The user must have the database privileges expected by `DfaExtractor.jar`, including access to `kpub_queue` and the LSS tables queried by `ExtractorWorker`.

## `db.password`

`db.password` is the Oracle password passed into `ExtractorFactory.setDbPwd()`.

`ExtractorService` calls:

```java
factory.setDbPwd(cfg.get("db.password"), cfg.getBoolOrDefault("db.password.encrypted", false));
```

This property is required. There is no code default. The value is set in the inspected `application.properties` file, but it is intentionally not repeated in this document because it is a credential.

Whether the password is treated as plain text or encrypted is controlled by `db.password.encrypted`.

## `db.password.encrypted`

`db.password.encrypted` tells the external extractor library whether `db.password` is encrypted.

The code default is:

```properties
db.password.encrypted=false
```

The current configured value is also `false`.

When this value is `false`, `ExtractorFactory.setDbPwd(password, false)` stores the password string as supplied. Bytecode inspection of `ExtractorFactory` shows that when this flag is `true`, the library calls a `decrypt()` method before storing the password. Therefore, set this to `true` only when `db.password` contains a value encrypted in the format expected by the extractor library.

Because the property is parsed with `Boolean.parseBoolean()`, only `true` means true. Values such as `yes`, `1`, or `encrypted` are parsed as false.

## `extractor.unitType`

`extractor.unitType` configures the unit type value on the external extractor factory.

`ExtractorService` calls:

```java
factory.setUnitType(cfg.getOrDefault("extractor.unitType", "DRV"));
```

The code default is:

```properties
extractor.unitType=DRV
```

The current configured value is also `DRV`.

Bytecode inspection of `DfaExtractor.jar` shows `ExtractorWorker` writes the configured value into extracted event output under the `UNIT_TYPE` field. In the inspected code path, this setting is not used by `QueueManager.getQueueRecords()`, whose query selects from `kpub_queue where status = 0 and processed = 0 order by q_date`.

# Queue Polling Parameters

## `queue.batch.size`

`queue.batch.size` controls how many queue records the application requests from the external `QueueManager` on each polling loop.

`StdHeaderPublisher` reads:

```java
int batchSize = config.getIntOrDefault("queue.batch.size", 100);
```

Then `ExtractorService.getBatch(batchSize)` delegates to:

```java
queueManager.getQueueRecords(batchSize);
```

The code default is:

```properties
queue.batch.size=100
```

The current configured value is also `100`.

A larger value can increase throughput by fetching more records per loop, but it also increases the amount of work submitted to the executor at once and can increase database, extractor, and Kafka load. A smaller value reduces burst size but may increase polling overhead.

The code does not validate that the value is positive before passing it to the external queue manager. Use a positive integer.

## `poll.initialDelay.millis`

`poll.initialDelay.millis` is the initial backoff delay, in milliseconds, used when no records are available or when queue polling fails.

`StdHeaderPublisher` reads:

```java
long initialDelay = config.getLongOrDefault("poll.initialDelay.millis", 250);
```

The code default is:

```properties
poll.initialDelay.millis=250
```

The current configured value is also `250`.

The application starts with `delay = initialDelay`. When a poll returns an empty batch or throws `SQLException`, the delay doubles up to `poll.maxDelay.millis`, then the application sleeps with jitter. After a non-empty batch is fetched, the delay resets to this value when `poll.idle.resetAfterSuccess=true`.

## `poll.maxDelay.millis`

`poll.maxDelay.millis` is the upper bound, in milliseconds, for polling backoff during idle or error periods.

`StdHeaderPublisher` reads:

```java
long maxDelay = config.getLongOrDefault("poll.maxDelay.millis", 15_000);
```

The code default is:

```properties
poll.maxDelay.millis=15000
```

The current configured value is also `15000`.

The backoff update is:

```java
delay = Math.min(maxDelay, delay * 2);
```

This value prevents idle polling from backing off indefinitely. Setting it too low increases idle database polling. Setting it too high can make the process slow to pick up new work after a long idle period.

## `poll.jitter.ratio`

`poll.jitter.ratio` randomizes each idle/error sleep around the current base delay.

`StdHeaderPublisher` reads:

```java
double jitterRatio = Double.parseDouble(config.getOrDefault("poll.jitter.ratio", "0.2"));
```

The code default is:

```properties
poll.jitter.ratio=0.2
```

The current configured value is also `0.2`.

The sleep calculation is:

```java
long jitter = (long) (baseDelayMs * jitterRatio * (rnd.nextDouble() * 2 - 1));
long sleep = Math.max(0, baseDelayMs + jitter);
```

With the current value of `0.2`, sleep time varies by approximately plus or minus 20 percent around the current base delay. For example, a base delay of `1000` ms sleeps for roughly `800` to `1200` ms.

Use a value between `0.0` and `1.0` for normal operation. The application does not enforce that range. Negative or very large values can produce surprising sleep behavior, though final sleep is never less than zero because of `Math.max(0, ...)`.

## `poll.idle.resetAfterSuccess`

`poll.idle.resetAfterSuccess` controls whether the current backoff delay is reset after the application fetches a non-empty batch.

`StdHeaderPublisher` reads:

```java
boolean resetAfterSuccess = config.getBoolOrDefault("poll.idle.resetAfterSuccess", true);
```

The code default is:

```properties
poll.idle.resetAfterSuccess=true
```

The current configured value is also `true`.

When true, a non-empty batch sets:

```java
delay = initialDelay;
```

This helps the application return to its fastest polling behavior after work appears. When false, the code leaves the current delay unchanged after a successful fetch. The application does not sleep after a successful batch, but the retained delay affects the next idle/error sleep calculation.

# Logging Parameters

The logging properties are loaded by the `start` script before Java starts. The script passes each value to Log4j2 as a `-Dlogging.file.*` JVM system property. Log4j2 reads those values from `src/main/resources/log4j2.xml`.

These properties are not read by `AppConfig.java`, because Log4j2 initializes before the application code loads `application.properties`.

## `logging.file.path`

`logging.file.path` sets the directory where Log4j2 writes the active application log and rolled log archives.

The startup default is:

```properties
logging.file.path=logs
```

The current configured value is also `logs`.

The active log path is built from `logging.file.path` and `logging.file.name`.

## `logging.file.name`

`logging.file.name` sets the active application log filename.

The startup default is:

```properties
logging.file.name=application.log
```

The current configured value is also `application.log`.

With the current logging path, the active log file is:

```text
logs/application.log
```

## `logging.file.pattern`

`logging.file.pattern` sets the archive filename pattern used when Log4j2 rolls the active log.

The startup default is:

```properties
logging.file.pattern=application-%d{yyyy-MM-dd}-%i.log.gz
```

The current configured value is also `application-%d{yyyy-MM-dd}-%i.log.gz`.

The `%d{yyyy-MM-dd}` token adds the rollover date, `%i` adds the rollover index for multiple files on the same day, and `.gz` enables gzip compression for archived logs.

## `logging.file.delete.glob`

`logging.file.delete.glob` selects which rolled log files are eligible for Log4j2 cleanup.

The startup default is:

```properties
logging.file.delete.glob=application-*.log*
```

The current configured value is also `application-*.log*`.

This is intentionally scoped to application log archives so the cleanup rule does not delete unrelated files in the log directory.

## `logging.file.max.size`

`logging.file.max.size` sets the maximum active log size before Log4j2 performs size-based rollover.

The startup default is:

```properties
logging.file.max.size=50 MB
```

The current configured value is also `50 MB`.

Log4j2 also rolls daily. If the active log reaches this size before the day changes, Log4j2 creates an indexed archive for that day.

## `logging.file.max.count`

`logging.file.max.count` sets the maximum retained rolled log file count.

The startup default is:

```properties
logging.file.max.count=14
```

The current configured value is also `14`.

Log4j2 uses this value both as the rollover strategy maximum and as the accumulated-file-count cleanup threshold for matching archives.

## `logging.file.max.age`

`logging.file.max.age` sets the maximum retained age for rolled log files.

The startup default is:

```properties
logging.file.max.age=P14D
```

The current configured value is also `P14D`.

`P14D` is Log4j2 duration syntax for 14 days. Rolled files matching `logging.file.delete.glob` become eligible for deletion when they are at least this old.

# Executor and Backpressure Parameters

## `executor.threads`

`executor.threads` sets the fixed number of worker threads used to process queue records.

`StdHeaderPublisher` reads:

```java
int threads = config.getIntOrDefault("executor.threads", 8);
```

The code default is:

```properties
executor.threads=8
```

The current configured value is also `8`.

The value is used for both the core and maximum thread count of a `ThreadPoolExecutor`. Worker threads are named `extract-worker-N`, are non-daemon threads, and are prestarted at application initialization.

Increasing this value can improve parallel extraction and publication throughput, but it can also increase concurrent database connections, Oracle query load, CPU usage, Kafka producer pressure, and memory usage. Decreasing it reduces concurrency and may improve stability under constrained downstream resources.

Use a positive integer. Zero or negative values will cause executor construction to fail.

## `executor.queue.capacity`

`executor.queue.capacity` sets the capacity of the bounded in-memory task queue used by the worker executor.

`StdHeaderPublisher` reads:

```java
int queueCap = config.getIntOrDefault("executor.queue.capacity", 256);
```

The code default is:

```properties
executor.queue.capacity=256
```

The current configured value is also `256`.

The executor uses:

```java
new ArrayBlockingQueue<>(queueCap)
```

and a `ThreadPoolExecutor.CallerRunsPolicy`. When the worker queue is full, task submission is pushed back to the polling thread, slowing intake and preventing unlimited memory growth.

Use a positive integer. Zero or negative values will cause `ArrayBlockingQueue` construction to fail.

# Kafka Producer Parameters

## Kafka Property Mapping

`AppConfig.asKafkaProps()` maps selected `kafka.*` application properties to Kafka producer property names. Only the mapped keys below are passed into the Kafka producer:

| Application property | Kafka producer property |
| --- | --- |
| `kafka.bootstrap.servers` | `bootstrap.servers` |
| `kafka.client.id` | `client.id` |
| `kafka.acks` | `acks` |
| `kafka.compression.type` | `compression.type` |
| `kafka.linger.ms` | `linger.ms` |
| `kafka.batch.size.bytes` | `batch.size` |
| `kafka.max.in.flight` | `max.in.flight.requests.per.connection` |
| `kafka.retries` | `retries` |
| `kafka.delivery.timeout.ms` | `delivery.timeout.ms` |

`KafkaPublisher` then adds:

```java
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=org.apache.kafka.common.serialization.StringSerializer
```

The application does not automatically pass through arbitrary `kafka.*` properties. For example, adding `kafka.security.protocol`, `kafka.sasl.*`, or `kafka.ssl.*` to `application.properties` would not affect the producer unless `AppConfig.asKafkaProps()` is changed to map those properties.

## `kafka.bootstrap.servers`

`kafka.bootstrap.servers` is the Kafka bootstrap broker list used to create the producer.

`AppConfig.asKafkaProps()` calls:

```java
k.put("bootstrap.servers", get("kafka.bootstrap.servers"));
```

This property is required. There is no code default.

The current configured value is a comma-separated list of six brokers:

```properties
kafka.bootstrap.servers=lcopikafl01a.seagate.com:29092,lcopikafl02a.seagate.com:29092,lcopikafl03a.seagate.com:29092,lcopikafl04a.seagate.com:29092,lcopikafl05a.seagate.com:29092,lcopikafl06a.seagate.com:29092
```

The producer uses this list to discover the Kafka cluster metadata. At least one listed broker must be reachable for the producer to initialize and send records.

## `kafka.topic`

`kafka.topic` is the destination topic used for each published message.

`StdHeaderPublisher` reads:

```java
String topic = config.get("kafka.topic");
```

The topic is passed into each `ExtractTask`, and `KafkaPublisher.publish()` creates:

```java
new ProducerRecord<>(topic, normalizedKeyJson, valueJson)
```

This property is required. There is no code default.

The current configured value is:

```properties
kafka.topic=STX_GFIT_SEATRACK_STD_HEADER_TOPIC
```

The file also contains a commented alternate topic:

```properties
#kafka.topic=STX_GFIT_SEATRACK_STD_HEADER_2_TOPIC
```

The commented topic is inactive. Switching topics requires editing or replacing the active `kafka.topic` line and restarting the process.

## `kafka.client.id`

`kafka.client.id` sets the Kafka producer `client.id`.

`AppConfig.asKafkaProps()` calls:

```java
k.put("client.id", getOrDefault("kafka.client.id", "dfa-extractor-producer"));
```

The code default is:

```properties
kafka.client.id=dfa-extractor-producer
```

The current configured value is also `dfa-extractor-producer`.

Kafka uses this identifier in logs, metrics, quotas, and broker-side request tracking. If multiple publisher instances run concurrently, using distinct client IDs can make operations and monitoring easier.

## `kafka.acks`

`kafka.acks` sets the Kafka producer acknowledgment policy.

`AppConfig.asKafkaProps()` calls:

```java
k.put("acks", getOrDefault("kafka.acks", "all"));
```

The code default is:

```properties
kafka.acks=all
```

The current configured value is also `all`.

With `all`, the producer waits for the leader and in-sync replicas required by the topic's `min.insync.replicas` policy. This favors durability over lowest latency. Other Kafka-supported values include `0` and `1`, but changing this value changes delivery guarantees and should be coordinated with topic replication settings.

## `kafka.compression.type`

`kafka.compression.type` sets the Kafka producer compression codec.

`AppConfig.asKafkaProps()` calls:

```java
k.put("compression.type", getOrDefault("kafka.compression.type", "snappy"));
```

The code default is:

```properties
kafka.compression.type=snappy
```

The current configured value is also `snappy`.

Compression reduces network and broker storage pressure at the cost of CPU. The startup script sets a Snappy native library path, which aligns with this default. If this value is changed, confirm the selected codec is supported by the deployed Kafka client and runtime environment.

## `kafka.linger.ms`

`kafka.linger.ms` sets the Kafka producer `linger.ms`.

`AppConfig.asKafkaProps()` calls:

```java
k.put("linger.ms", getOrDefault("kafka.linger.ms", "20"));
```

The code default is:

```properties
kafka.linger.ms=20
```

The current configured value is also `20`.

This value allows the producer to wait briefly for more records before sending a batch. A higher value can improve batching and compression efficiency but adds latency. A lower value reduces artificial wait time but can produce smaller batches.

## `kafka.batch.size.bytes`

`kafka.batch.size.bytes` sets the Kafka producer `batch.size` property.

`AppConfig.asKafkaProps()` calls:

```java
k.put("batch.size", getOrDefault("kafka.batch.size.bytes", "131072"));
```

The code default is:

```properties
kafka.batch.size.bytes=131072
```

The current configured value is also `131072`, or 128 KiB.

This is the producer's per-partition batch buffer size in bytes. Larger values can improve throughput for high-volume publishing but increase memory use. Smaller values can reduce memory pressure but may lower batching efficiency.

## `kafka.max.in.flight`

`kafka.max.in.flight` maps to Kafka producer `max.in.flight.requests.per.connection`.

`AppConfig.asKafkaProps()` calls:

```java
k.put("max.in.flight.requests.per.connection", getOrDefault("kafka.max.in.flight", "5"));
```

The code default is:

```properties
kafka.max.in.flight=5
```

The current configured value is also `5`.

This controls how many unacknowledged requests the producer can have on a broker connection. Higher values can improve throughput. Lower values reduce the number of outstanding sends and may be used when strict ordering considerations are more important.

With the current producer configuration, idempotence is not explicitly enabled by application code. If ordering or duplicate prevention requirements change, evaluate this value together with Kafka producer idempotence and retry settings.

## `kafka.retries`

`kafka.retries` sets the Kafka producer retry count.

`AppConfig.asKafkaProps()` calls:

```java
k.put("retries", getOrDefault("kafka.retries", "10"));
```

The code default is:

```properties
kafka.retries=10
```

The current configured value is also `10`.

Retries allow the producer to recover from transient Kafka errors. Retries happen within the constraints of `kafka.delivery.timeout.ms`. Increasing retries may improve resilience to temporary broker or network issues, but if errors persist past the delivery timeout the send still fails.

## `kafka.delivery.timeout.ms`

`kafka.delivery.timeout.ms` sets the Kafka producer `delivery.timeout.ms`.

`AppConfig.asKafkaProps()` calls:

```java
k.put("delivery.timeout.ms", getOrDefault("kafka.delivery.timeout.ms", "120000"));
```

The code default is:

```properties
kafka.delivery.timeout.ms=120000
```

The current configured value is also `120000`, or 120 seconds.

This is the upper bound on the time Kafka will spend trying to deliver a record, including batching, retries, and broker acknowledgments. It should be greater than or equal to the Kafka client's related timing constraints such as `request.timeout.ms` and `linger.ms`.

# Application-Level Kafka Send Wait Parameters

## `kafka.await.send`

`kafka.await.send` is an application-level setting, not a Kafka producer property. It determines whether `KafkaPublisher.publish()` waits for the Kafka send `Future` before returning to the `ExtractTask`.

`StdHeaderPublisher` reads:

```java
boolean awaitSend = config.getBoolOrDefault("kafka.await.send", true);
```

The code default is:

```properties
kafka.await.send=true
```

The current configured value is also `true`.

When true, `KafkaPublisher.publish()` calls:

```java
future.get(awaitTimeoutMillis, TimeUnit.MILLISECONDS);
```

and returns `true` only after Kafka returns `RecordMetadata`. This makes task success closely reflect confirmed Kafka send completion.

When false, `publish()` returns `true` immediately after `producer.send()` accepts the record. The callback may still log a later Kafka failure, but the `ExtractTask` may already have reported success. That can cause the main loop to mark queue records processed before the Kafka broker has actually acknowledged them.

For this application's queue-update pattern, `true` is the safer default.

## `kafka.await.timeout.millis`

`kafka.await.timeout.millis` is the maximum time, in milliseconds, that `KafkaPublisher.publish()` waits for an individual Kafka send when `kafka.await.send=true`.

`StdHeaderPublisher` reads:

```java
long awaitTimeout = config.getLongOrDefault("kafka.await.timeout.millis", 30000);
```

The code default is:

```properties
kafka.await.timeout.millis=30000
```

The current configured value is also `30000`, or 30 seconds.

If the send does not complete within this time, `future.get()` throws, `KafkaPublisher.publish()` logs an exception, increments the error counter, and returns `false`. The corresponding queue record is not included in the success list and is therefore not updated as processed by this application loop.

This timeout is shorter than the current Kafka producer `delivery.timeout.ms` of 120 seconds. That means the application can stop waiting and treat a send as failed before the Kafka producer's own delivery timeout has fully elapsed.

# Behavior When Properties Are Missing

| Property group | Missing-key behavior |
| --- | --- |
| `db.url`, `db.user`, `db.password`, `kafka.bootstrap.servers`, `kafka.topic` | Required. Missing keys throw `IllegalArgumentException`. |
| Polling, executor, extractor unit type, Kafka tuning, and await settings | Optional. Missing keys use the code defaults documented above. |
| Logging settings | Optional. Missing keys use the startup defaults passed from `start` into Log4j2. |
| Unknown extra keys | Ignored unless the Java code is changed to read them. |
| Commented keys | Ignored by Java `Properties.load()`. |

# Operational Change Guidance

Change database settings only when intentionally switching the source Oracle environment. The application does not support dynamic database profile selection; the active root `application.properties` file is the runtime source of truth.

Change `queue.batch.size`, `executor.threads`, and `executor.queue.capacity` together when tuning throughput. These values jointly determine how much work can be fetched, queued, and processed concurrently.

Keep `kafka.await.send=true` unless the operational requirement explicitly favors speed over queue/Kafka acknowledgment alignment. With `false`, the application can mark a record processed before the broker confirms the send.

Add new Kafka client settings in code, not just in the properties file. `AppConfig.asKafkaProps()` currently maps only the documented Kafka producer properties.

Do not store plain-text production credentials in long-lived documentation. The active file currently contains a password value; this reference documents the property behavior without duplicating the secret.

# Active Properties Template

The inspected file has the following active parameter structure. The database password is shown as a placeholder.

```properties
# --- Extractor / DB ---
db.url=jdbc:oracle:thin:@lcopidbol004.seagate.com:1521:lss
db.user=lss
db.password=<redacted>
db.password.encrypted=false
extractor.unitType=DRV

# --- Queue / polling ---
queue.batch.size=100
poll.initialDelay.millis=250
poll.maxDelay.millis=15000
poll.jitter.ratio=0.2
poll.idle.resetAfterSuccess=true

# --- Logging ---
logging.file.path=logs
logging.file.name=application.log
logging.file.pattern=application-%d{yyyy-MM-dd}-%i.log.gz
logging.file.delete.glob=application-*.log*
logging.file.max.size=50 MB
logging.file.max.count=14
logging.file.max.age=P14D

# --- Concurrency / backpressure ---
executor.threads=8
executor.queue.capacity=256

# --- Kafka ---
kafka.bootstrap.servers=lcopikafl01a.seagate.com:29092,lcopikafl02a.seagate.com:29092,lcopikafl03a.seagate.com:29092,lcopikafl04a.seagate.com:29092,lcopikafl05a.seagate.com:29092,lcopikafl06a.seagate.com:29092
kafka.topic=STX_GFIT_SEATRACK_STD_HEADER_TOPIC
kafka.client.id=dfa-extractor-producer
kafka.acks=all
kafka.compression.type=snappy
kafka.linger.ms=20
kafka.batch.size.bytes=131072
kafka.max.in.flight=5
kafka.retries=10
kafka.delivery.timeout.ms=120000
kafka.await.send=true
kafka.await.timeout.millis=30000
```

# Figure Inventory

No diagrams or screenshots were required or extracted for this configuration reference.
