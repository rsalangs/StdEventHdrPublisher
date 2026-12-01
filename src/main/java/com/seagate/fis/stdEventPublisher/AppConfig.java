package com.seagate.fis.stdEventPublisher;

// #import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Loads application settings and builds Kafka producer properties.
 *
 * <p>Reads {@code application.properties} from the classpath or accepts a
 * caller-provided input stream. It exposes typed settings for queue polling
 * and worker execution and applies defaults when building producer properties.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class AppConfig {

    private final Properties props = new Properties();

    public AppConfig() {
        try (InputStream in = Thread.currentThread()
                .getContextClassLoader()
                .getResourceAsStream("application.properties")) {
            if (in == null) {
                throw new IllegalStateException("application.properties not found on classpath");
            }
            props.load(in);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load application.properties", e);
        }
    }

    public AppConfig(InputStream inputStream) {
        try {
            if (inputStream == null)
                throw new IOException("InputStream is null");

            props.load(inputStream);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load config from InputStream", e);
        }
    }

    public String get(String key) {
        String v = props.getProperty(key);
        if (v == null) {
            throw new IllegalArgumentException("Missing required property: " + key);
        }
        return v.trim();
    }

    public String getOrDefault(String key, String def) {
        String v = props.getProperty(key);
        return v == null ? def : v.trim();
    }

    public int getInt(String key) {
        return Integer.parseInt(get(key));
    }

    public int getIntOrDefault(String key, int def) {
        String v = props.getProperty(key);
        return v == null ? def : Integer.parseInt(v.trim());
    }

    public long getLongOrDefault(String key, long def) {
        String v = props.getProperty(key);
        return v == null ? def : Long.parseLong(v.trim());
    }

    public boolean getBoolOrDefault(String key, boolean def) {
        String v = props.getProperty(key);
        return v == null ? def : Boolean.parseBoolean(v.trim());
    }

    public Properties asKafkaProps() {
        Properties k = new Properties();
        k.put("bootstrap.servers", get("kafka.bootstrap.servers"));
        k.put("client.id", getOrDefault("kafka.client.id", "dfa-extractor-producer"));
        k.put("acks", getOrDefault("kafka.acks", "all"));
        k.put("compression.type", getOrDefault("kafka.compression.type", "snappy"));
        k.put("linger.ms", getOrDefault("kafka.linger.ms", "20"));
        k.put("batch.size", getOrDefault("kafka.batch.size.bytes", "131072"));
        k.put("max.in.flight.requests.per.connection", getOrDefault("kafka.max.in.flight", "5"));
        k.put("retries", getOrDefault("kafka.retries", "10"));
        k.put("delivery.timeout.ms", getOrDefault("kafka.delivery.timeout.ms", "120000"));
        // Key and value serializers are set by KafkaPublisher
        return k;
    }
}

