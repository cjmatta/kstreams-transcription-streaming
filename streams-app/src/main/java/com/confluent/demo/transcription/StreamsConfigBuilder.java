package com.confluent.demo.transcription;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;

import java.util.Properties;

/**
 * Builder for Kafka Streams configuration properties.
 *
 * Combines base Kafka security config from KafkaConfig with Streams-specific settings.
 * Supports instance-specific overrides for port and state directory.
 */
public final class StreamsConfigBuilder {

    public static final String APPLICATION_ID = "transcription-streams";
    public static final String STATE_STORE_NAME = "transcription-store";
    public static final String TOPIC_NAME = "transcription-segments";

    private static final int DEFAULT_PORT = 8081;
    private static final String DEFAULT_STATE_DIR = "/tmp/kafka-streams";
    private static final int NUM_STANDBY_REPLICAS = 1;
    private static final int REPLICATION_FACTOR = 3;

    private int port = DEFAULT_PORT;
    private String stateDir = DEFAULT_STATE_DIR;
    private String host = "localhost";

    private StreamsConfigBuilder() {
        // Use static factory method
    }

    /**
     * Creates a new builder instance.
     */
    public static StreamsConfigBuilder builder() {
        return new StreamsConfigBuilder();
    }

    /**
     * Sets the HTTP server port for this instance (used for Interactive Queries discovery).
     * Default: 8081
     */
    public StreamsConfigBuilder port(int port) {
        this.port = port;
        return this;
    }

    /**
     * Sets the state directory for RocksDB state stores.
     * Should be unique per instance to avoid conflicts.
     * Default: /tmp/kafka-streams
     */
    public StreamsConfigBuilder stateDir(String stateDir) {
        this.stateDir = stateDir;
        return this;
    }

    /**
     * Sets the host for this instance (used for Interactive Queries discovery).
     * Default: localhost
     */
    public StreamsConfigBuilder host(String host) {
        this.host = host;
        return this;
    }

    /**
     * Builds the complete Kafka Streams configuration properties.
     *
     * Configuration includes:
     * - Base Kafka security from KafkaConfig (SASL_SSL for Confluent Cloud)
     * - Schema Registry configuration
     * - Application ID: transcription-streams
     * - Standby replicas: 1 (for hot standby failover)
     * - Replication factor: 3 (for changelog topics in Confluent Cloud)
     * - Instance-specific application.server for Interactive Queries
     * - Instance-specific state.dir for RocksDB
     */
    public Properties build() {
        Properties props = new Properties();

        // Base Kafka configuration (bootstrap servers + SASL_SSL security)
        props.putAll(KafkaConfig.getBaseKafkaProperties());

        // Schema Registry configuration
        props.putAll(KafkaConfig.getSchemaRegistryProperties());

        // Streams application ID (also the consumer group ID)
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);

        // Default SerDes - using String for keys
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());

        // Standby replicas for hot failover
        props.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, NUM_STANDBY_REPLICAS);

        // Fast failover detection settings
        // session.timeout.ms: Time before consumer considered dead (default 45s, min 6s)
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 6000);
        // heartbeat.interval.ms: Heartbeat frequency (should be 1/3 of session timeout)
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 2000);

        // Replication factor for internal changelog topics (Confluent Cloud requires 3)
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, REPLICATION_FACTOR);

        // Instance-specific configuration for Interactive Queries discovery
        props.put(StreamsConfig.APPLICATION_SERVER_CONFIG, host + ":" + port);

        // Instance-specific state directory
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);

        return props;
    }

    /**
     * Returns the configured port.
     */
    public int getPort() {
        return port;
    }

    /**
     * Returns the configured host.
     */
    public String getHost() {
        return host;
    }

    /**
     * Returns the configured state directory.
     */
    public String getStateDir() {
        return stateDir;
    }

    /**
     * Returns the application server string (host:port) for Interactive Queries.
     */
    public String getApplicationServer() {
        return host + ":" + port;
    }
}
