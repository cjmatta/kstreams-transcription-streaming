package com.confluent.demo.transcription;

import java.util.Properties;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;

/**
 * Kafka configuration utility that reads connection settings from environment variables.
 *
 * Required environment variables:
 * - BOOTSTRAP_SERVERS: Kafka bootstrap servers
 * - CLUSTER_API_KEY: Kafka cluster API key
 * - CLUSTER_API_SECRET: Kafka cluster API secret
 * - SCHEMA_REGISTRY_URL: Schema Registry URL
 * - SCHEMA_REGISTRY_API_KEY: Schema Registry API key
 * - SCHEMA_REGISTRY_API_SECRET: Schema Registry API secret
 */
public final class KafkaConfig {

    private KafkaConfig() {
        // Utility class - no instantiation
    }

    public static String getBootstrapServers() {
        return getRequiredEnv("BOOTSTRAP_SERVERS");
    }

    public static String getClusterApiKey() {
        return getRequiredEnv("CLUSTER_API_KEY");
    }

    public static String getClusterApiSecret() {
        return getRequiredEnv("CLUSTER_API_SECRET");
    }

    public static String getSchemaRegistryUrl() {
        return getRequiredEnv("SCHEMA_REGISTRY_URL");
    }

    public static String getSchemaRegistryApiKey() {
        return getRequiredEnv("SCHEMA_REGISTRY_API_KEY");
    }

    public static String getSchemaRegistryApiSecret() {
        return getRequiredEnv("SCHEMA_REGISTRY_API_SECRET");
    }

    /**
     * Returns base Kafka properties with security configuration for Confluent Cloud.
     */
    public static Properties getBaseKafkaProperties() {
        var props = new Properties();
        props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, getBootstrapServers());
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        props.put(SaslConfigs.SASL_JAAS_CONFIG, String.format(
            "org.apache.kafka.common.security.plain.PlainLoginModule required " +
            "username=\"%s\" password=\"%s\";",
            getClusterApiKey(), getClusterApiSecret()
        ));
        return props;
    }

    /**
     * Returns Schema Registry configuration properties.
     */
    public static Properties getSchemaRegistryProperties() {
        var props = new Properties();
        props.put("schema.registry.url", getSchemaRegistryUrl());
        props.put("basic.auth.credentials.source", "USER_INFO");
        props.put("basic.auth.user.info",
            getSchemaRegistryApiKey() + ":" + getSchemaRegistryApiSecret());
        return props;
    }

    private static String getRequiredEnv(String name) {
        var value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                "Required environment variable " + name + " is not set. " +
                "Use 'op run --env-file=.env.template -- <command>' to inject secrets."
            );
        }
        return value;
    }
}
