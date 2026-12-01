package com.seagate.fis.stdEventPublisher;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.JsonNode;

import com.seagate.fis.stdEventPublisher.util.JsonConverter;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publishes extracted events to Kafka as JSON.
 *
 * <p>Compacts the JSON key and payload and sets the {@code content-type} header
 * to {@code application/json}. When acknowledgment waiting is enabled, each
 * call waits up to the configured timeout for the send result.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class KafkaPublisher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaPublisher.class);

    private final KafkaProducer<String, String> producer;
    //private final KafkaProducer<String, byte[]> bytesProducer;
    private final boolean awaitSend;
    private final long awaitTimeoutMillis;
    private final AtomicLong successCount = new AtomicLong();
    private final AtomicLong errorCount = new AtomicLong();

    public KafkaPublisher(Properties baseProps, boolean awaitSend, long awaitTimeoutMillis) {
        Properties p = new Properties();
        p.putAll(baseProps);
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());

        //p.put("value.serializer", ByteArraySerializer.class.getName());

        this.producer = new KafkaProducer<>(p);
        this.awaitSend = awaitSend;
        this.awaitTimeoutMillis = awaitTimeoutMillis;
    }

    /**
     * Publish where:
     *   - topic: Kafka topic
     *   - keyJson: JSON string for the key (validated/normalized before send)
     *   - valueBytes: byte[] JSON payload sent as-is
     *   - cb: optional Kafka callback
     */
    public boolean publish(String topic, String keyJson, byte[] valueBytes, Callback cb) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(keyJson, "keyJson");
        Objects.requireNonNull(valueBytes, "valueBytes");

        try {
            // 1) Validate/normalize key JSON (if you want to enforce key is JSON)
            String normalizedKeyJson;
            try {
                JsonNode keyNode = JsonConverter.convertStringToJson(keyJson);
                normalizedKeyJson = JsonConverter.toCompactJson(keyNode); // stable, compact JSON
            } catch (Exception e) {
                // If you want to allow non-JSON keys, handle differently here.
                log.error("Key is not valid JSON: {}", e.toString(), e);
                errorCount.incrementAndGet();
                return false;
            }

            // 2) Parse and normalize value JSON from bytes
            JsonNode valueNode = JsonConverter.convertByteArrayToJson(valueBytes);
            String valueJson = JsonConverter.toCompactJson(valueNode);

            // 3) Build ProducerRecord<String, String>
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, normalizedKeyJson, valueJson);
            // (Optional) add a content-type header so downstream knows it's JSON
            record.headers().add(new RecordHeader("content-type", "application/json".getBytes(StandardCharsets.UTF_8)));

            // Track whether we already counted this result to avoid double-counting
            // when awaitSend=true and the callback fires after future.get() throws.
            AtomicBoolean counted = new AtomicBoolean(false);

            var future = producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    if (counted.compareAndSet(false, true)) {
                        errorCount.incrementAndGet();
                    }
                    log.error("Kafka send failed: topic={}, partition={}, keySizeChars={}, valueSizeChars={}, error={}",
                            topic,
                            metadata == null ? null : metadata.partition(),
                            normalizedKeyJson.length(),
                            valueJson.length(),
                            exception.toString(), exception);
                } else {
                    if (counted.compareAndSet(false, true)) {
                        successCount.incrementAndGet();
                    }
                    log.debug("Kafka send ok: topic={}, partition={}, offset={}, timestamp={}",
                            metadata.topic(), metadata.partition(), metadata.offset(), metadata.timestamp());
                }
                if (cb != null) {
                    cb.onCompletion(metadata, exception);
                }
            });

            if (awaitSend) {
                // Ensure delivery before returning.
                // If this throws, the outer catch will count the error (callback may fire after).
                try {
                    RecordMetadata rm = future.get(awaitTimeoutMillis, TimeUnit.MILLISECONDS);
                    return rm != null;
                } catch (Exception e) {
                    // Mark as counted so the callback (which may still fire) does not double-count.
                    counted.set(true);
                    errorCount.incrementAndGet();
                    log.error("Kafka publish exception for topic={}, msg={}", topic, e.toString(), e);
                    return false;
                }
            }
            return true;

        } catch (Exception e) {
            errorCount.incrementAndGet();
            log.error("Kafka publish exception for topic={}, msg={}", topic, e.toString(), e);
            return false;
        }
    }

    /*public boolean publish_valueBytes(String topic, String keyJson, byte[] valueBytes, Callback cb) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(keyJson, "keyJson");
        Objects.requireNonNull(valueBytes, "valueBytes");

        try {
            // 1) Validate/normalize key JSON (if you want to enforce key is JSON)
            String normalizedKeyJson;
            try {
                JsonNode keyNode = JsonConverter.convertStringToJson(keyJson);
                normalizedKeyJson = JsonConverter.toCompactJson(keyNode); // stable, compact JSON
            } catch (Exception e) {
                // If you want to allow non-JSON keys, handle differently here.
                log.error("Key is not valid JSON: {}", e.toString(), e);
                errorCount.incrementAndGet();
                return false;
            }

            ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic, normalizedKeyJson, valueBytes);
            // (Optional) add a content-type header so downstream knows it's JSON
            record.headers().add(new RecordHeader("content-type", "application/json".getBytes(StandardCharsets.UTF_8)));

            var future = bytesProducer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    errorCount.incrementAndGet();
                    log.error("Kafka send failed: topic={}, partition={}, keySizeChars={}, valueSizeBytes={}, error={}",
                            topic,
                            metadata == null ? null : metadata.partition(),
                            normalizedKeyJson.length(),
                            valueBytes.length,
                            exception.toString(), exception);
                } else {
                    successCount.incrementAndGet();
                    log.debug("Kafka send ok: topic={}, partition={}, offset={}, timestamp={}",
                            metadata.topic(), metadata.partition(), metadata.offset(), metadata.timestamp());
                }
                if (cb != null) {
                    cb.onCompletion(metadata, exception);
                }
            });

            if (awaitSend) {
                // Ensure delivery before returning
                RecordMetadata rm = future.get(awaitTimeoutMillis, TimeUnit.MILLISECONDS);
                return rm != null;
            }
            return true;

        } catch (Exception e) {
            errorCount.incrementAndGet();
            log.error("Kafka publish exception for topic={}, msg={}", topic, e.toString(), e);
            return false;
        }
    }*/

    public long getSuccessCount() { return successCount.get(); }
    public long getErrorCount() { return errorCount.get(); }

    @Override
    public void close() {
        try { producer.flush(); } catch (Exception ignore) { }
        try { producer.close(); } catch (Exception ignore) { }
    }
}
