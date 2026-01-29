package com.confluent.demo.transcription.model;

import io.confluent.kafka.streams.serdes.json.KafkaJsonSchemaSerde;
import org.apache.kafka.common.serialization.Serde;

import java.util.HashMap;
import java.util.Map;

/**
 * Factory for creating Confluent JSON Schema Serdes that integrate with Schema Registry.
 *
 * These serdes validate messages against registered JSON schemas and support schema evolution.
 */
public final class JsonSerde {

    private JsonSerde() {
        // Utility class
    }

    /**
     * Creates a configured Serde for TranscriptionSegment.
     *
     * @param schemaRegistryUrl Schema Registry URL
     * @param apiKey Schema Registry API key
     * @param apiSecret Schema Registry API secret
     * @param isKey true if this serde is for keys, false for values
     * @return Configured Serde
     */
    public static Serde<TranscriptionSegment> transcriptionSegmentSerde(
            String schemaRegistryUrl,
            String apiKey,
            String apiSecret,
            boolean isKey) {
        return createSerde(TranscriptionSegment.class, schemaRegistryUrl, apiKey, apiSecret, isKey);
    }

    /**
     * Creates a configured Serde for TranscriptionState (used in KTable).
     *
     * @param schemaRegistryUrl Schema Registry URL
     * @param apiKey Schema Registry API key
     * @param apiSecret Schema Registry API secret
     * @param isKey true if this serde is for keys, false for values
     * @return Configured Serde
     */
    public static Serde<TranscriptionState> transcriptionStateSerde(
            String schemaRegistryUrl,
            String apiKey,
            String apiSecret,
            boolean isKey) {
        return createSerde(TranscriptionState.class, schemaRegistryUrl, apiKey, apiSecret, isKey);
    }

    /**
     * Creates a configured KafkaJsonSchemaSerde for the given type.
     *
     * @param type The class type to serialize/deserialize
     * @param schemaRegistryUrl Schema Registry URL
     * @param apiKey Schema Registry API key
     * @param apiSecret Schema Registry API secret
     * @param isKey true if this serde is for keys, false for values
     * @param <T> The type parameter
     * @return Configured Serde
     */
    public static <T> Serde<T> createSerde(
            Class<T> type,
            String schemaRegistryUrl,
            String apiKey,
            String apiSecret,
            boolean isKey) {

        Map<String, Object> config = new HashMap<>();
        config.put("schema.registry.url", schemaRegistryUrl);
        config.put("basic.auth.credentials.source", "USER_INFO");
        config.put("basic.auth.user.info", apiKey + ":" + apiSecret);
        config.put("json.value.type", type);
        config.put("auto.register.schemas", true);

        KafkaJsonSchemaSerde<T> serde = new KafkaJsonSchemaSerde<>(type);
        serde.configure(config, isKey);

        return serde;
    }

    /**
     * Creates Serde configuration map for use with Kafka Streams.
     * Use this when configuring serdes via StreamsConfig.
     *
     * @param schemaRegistryUrl Schema Registry URL
     * @param apiKey Schema Registry API key
     * @param apiSecret Schema Registry API secret
     * @return Configuration map
     */
    public static Map<String, Object> serdeConfig(
            String schemaRegistryUrl,
            String apiKey,
            String apiSecret) {

        Map<String, Object> config = new HashMap<>();
        config.put("schema.registry.url", schemaRegistryUrl);
        config.put("basic.auth.credentials.source", "USER_INFO");
        config.put("basic.auth.user.info", apiKey + ":" + apiSecret);
        config.put("auto.register.schemas", true);
        return config;
    }
}
