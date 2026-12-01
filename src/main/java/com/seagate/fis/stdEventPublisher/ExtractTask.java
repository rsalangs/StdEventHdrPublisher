package com.seagate.fis.stdEventPublisher;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Callable;

import org.apache.kafka.clients.producer.Callback;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.seagate.fis.ext.*;

/**
 * Extracts and publishes the event for a single queue record.
 *
 * <p>Builds the Kafka key from the queue record's serial number or, when it
 * is unavailable, from the extracted JSON payload. Each task obtains and
 * releases its own extractor worker.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class ExtractTask implements Callable<Boolean> {

    /**
     * Logger instance for logging task-related information.
     */
    private static final Logger log = LoggerFactory.getLogger(ExtractTask.class);

    /**
     * ObjectMapper instance for JSON serialization and deserialization.
     */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final ExtractorService extractorService;
    private final KafkaPublisher publisher;
    private final String topic;
    private final QueueRecord record;

    /**
     * Constructs an ExtractTask instance.
     *
     * @param extractorService The service used to extract data from the queue record.
     * @param publisher        The Kafka publisher used to publish the extracted data.
     * @param topic            The Kafka topic to which the data will be published.
     * @param record           The queue record to be processed.
     */
    public ExtractTask(ExtractorService extractorService,
                       KafkaPublisher publisher,
                       String topic,
                       QueueRecord record) {
        this.extractorService = extractorService;
        this.publisher = publisher;
        this.topic = topic;
        this.record = record;
    }

    /**
     * Executes the task, which involves extracting data from the queue record,
     * building a JSON key, and publishing the data to the Kafka topic.
     *
     * @return true if the data was successfully published, false otherwise.
     */
    @Override
    public Boolean call() {
        ExtractorWorker worker = null;

        try {
            worker = extractorService.newWorker();

            byte[] valueJson = worker.getEvent(record); // returns JSON bytes

            if (record.getStatus() == QueueRecord.statusError) {
                log.warn("Worker returned error status for record: {}", safeErrMsg(record));
                return false;
            }

            final String serial = tryGetSerial(record);
            final String effectiveSerial = (serial == null || serial.isEmpty())
                    ? extractSerialFromValue(valueJson)
                    : serial;

            String keyJson = buildKeyJson(effectiveSerial);

            Callback cb = (meta, ex) -> {
                if (ex != null) {
                    log.warn("Publish failed for serial={}: {}", effectiveSerial, ex.toString());
                } else {
                    log.debug("Published serial={} to topic={}, partition={}, offset={}",
                            effectiveSerial, meta.topic(), meta.partition(), meta.offset());
                }
            };

            boolean ok = publisher.publish(topic, keyJson, valueJson, cb);
            if (!ok) {
                log.warn("Publish returned false for serial={}", effectiveSerial);
                setRecordError(record, "Kafka publish failed for serial=" + effectiveSerial);
            }
            return ok;
        } catch (SQLException sqlEx) {
            String msg = "Worker SQL error: " + sqlEx.toString();
            log.error("Worker SQL error for record: {}", msg, sqlEx);
            setRecordError(record, msg);
            return false;
        } catch (Exception e) {
            String msg = "Task failed: " + e.toString();
            log.error("Task failed for record: {}", msg, e);
            setRecordError(record, msg);
            return false;
        } finally {
            if (worker != null) {
                try { worker.shutdown(); } catch (Exception ignore) { }
            }
        }
    }

    /**
     * Builds a JSON key for the Kafka message using the provided serial number.
     *
     * @param serial The serial number to include in the JSON key.
     * @return A JSON string representing the key.
     * @throws Exception If JSON serialization fails.
     */
    private String buildKeyJson(String serial) throws Exception {
        Map<String, Object> m = new HashMap<>();
        m.put("SERIAL_NUM", serial == null ? "" : serial);
        return MAPPER.writeValueAsString(m);
    }

    /**
     * Extracts the serial number from the value JSON.
     *
     * @param valueJson The JSON byte array containing the data.
     * @return The extracted serial number, or an empty string if not found.
     */
    private String extractSerialFromValue(byte[] valueJson) {
        try {
            var node = MAPPER.readTree(valueJson);
            var v = node.get("SERIAL_NUM");
            return v == null || v.isNull() ? "" : v.asText();
        } catch (Exception e) {
            log.debug("Failed to parse serial from value JSON: {}", e.toString());
            return "";
        }
    }

    /**
     * Attempts to retrieve the serial number from the QueueRecord using reflection.
     *
     * @param rec The queue record.
     * @return The serial number, or null if not found.
     */
    private String tryGetSerial(QueueRecord rec) {
        try {
            // Try common method names across implementations
            try {
                var m = rec.getClass().getMethod("getSerialNum");
                Object v = m.invoke(rec);
                return v == null ? null : v.toString();
            } catch (NoSuchMethodException ignore) { }
            try {
                var m = rec.getClass().getMethod("getSerialNumber");
                Object v = m.invoke(rec);
                return v == null ? null : v.toString();
            } catch (NoSuchMethodException ignore) { }
        } catch (Exception e) {
            log.debug("Reflection failed to get serial: {}", e.toString());
        }
        return null;
    }

    /**
     * Safely retrieves the error message from the QueueRecord using reflection.
     *
     * @param rec The queue record.
     * @return The error message, or an empty string if not found.
     */
    /**
     * Safely retrieves the error message from the QueueRecord using reflection.
     *
     * @param rec The queue record.
     * @return The error message, or an empty string if not found.
     */
    private String safeErrMsg(QueueRecord rec) {
        try {
            var m = rec.getClass().getMethod("getErrMsg");
            Object v = m.invoke(rec);
            return v == null ? "" : v.toString();
        } catch (Exception ignore) {
            return "";
        }
    }

    /**
     * Sets the error status and error message on the QueueRecord using reflection.
     * This ensures that failed records have their error state persisted when
     * updateProcessed is called.
     *
     * @param rec   The queue record to mark as errored.
     * @param error The error message to set.
     */
    private void setRecordError(QueueRecord rec, String error) {
        // Set status to error
        try {
            var m = rec.getClass().getMethod("setStatus", int.class);
            m.invoke(rec, QueueRecord.statusError);
        } catch (Exception e) {
            log.warn("Failed to set error status on record via reflection: {}", e.toString());
        }
        // Set error message
        try {
            var m = rec.getClass().getMethod("setErrMsg", String.class);
            m.invoke(rec, error);
        } catch (Exception e) {
            log.warn("Failed to set error message on record via reflection: {}", e.toString());
        }
    }
}
