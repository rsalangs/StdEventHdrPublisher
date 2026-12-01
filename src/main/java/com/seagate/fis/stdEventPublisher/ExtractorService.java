package com.seagate.fis.stdEventPublisher;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// NOTE: Adjust these imports to match your DfaExtractor.jar package names.
import com.seagate.fis.ext.*;

/**
 * Connects the publisher to the database-backed extraction queue.
 *
 * <p>Uses the extractor library to fetch batches and obtain workers that
 * generate event payloads. After processing, it submits the records' statuses
 * to the queue manager for update.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class ExtractorService implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ExtractorService.class);

    private final ExtractorFactory factory;
    private final QueueManager queueManager;

    public ExtractorService(AppConfig cfg) {
        try {
            this.factory = ExtractorFactory.getInstance();
            factory.setDbUrl(cfg.get("db.url"));
            factory.setDbUser(cfg.get("db.user"));
            factory.setDbPwd(cfg.get("db.password"), cfg.getBoolOrDefault("db.password.encrypted", false));
            factory.setUnitType(cfg.getOrDefault("extractor.unitType", "DRV"));

            this.queueManager = factory.getQueueManager();
            log.info("ExtractorService initialized");
        } catch (Exception e) {
            throw new RuntimeException("Failed to initialize ExtractorService", e);
        }
    }

    public List<QueueRecord> getBatch(int batchSize) throws SQLException {
        ArrayList<QueueRecord> recs = queueManager.getQueueRecords(batchSize);
        return recs == null ? List.of() : recs;
    }

    public ExtractorWorker newWorker() throws SQLException {
        return factory.getWorker();
    }

    public void updateProcessed(Collection<QueueRecord> processed) {
        if (processed == null || processed.isEmpty()) return;
        try {
            queueManager.updateStatus(new ArrayList<>(processed));
        } catch (Exception e) {
            log.error("Failed to update processed status for {} records", processed.size(), e);
        }
    }

    @Override
    public void close() {
        try {
            queueManager.shutdown();
        } catch (Exception ignore) { }
//        try {
//            factory.shutdown(); // If available; ignore if not present
//        } catch (Throwable ignore) { }
    }
}
