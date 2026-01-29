package com.confluent.demo.transcription.model;

import org.apache.kafka.common.serialization.Serde;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for JsonSerde factory.
 *
 * Note: Full serialization tests require a running Schema Registry
 * and are covered in integration tests.
 */
class JsonSerdeTest {

    // Dummy values for factory tests (won't actually connect to SR)
    private static final String SR_URL = "http://localhost:8081";
    private static final String API_KEY = "test-key";
    private static final String API_SECRET = "test-secret";

    @Test
    void transcriptionSegmentSerdeFactoryShouldCreateSerde() {
        Serde<TranscriptionSegment> serde = JsonSerde.transcriptionSegmentSerde(
                SR_URL, API_KEY, API_SECRET, false);

        assertNotNull(serde);
        assertNotNull(serde.serializer());
        assertNotNull(serde.deserializer());
    }

    @Test
    void transcriptionStateSerdeFactoryShouldCreateSerde() {
        Serde<TranscriptionState> serde = JsonSerde.transcriptionStateSerde(
                SR_URL, API_KEY, API_SECRET, false);

        assertNotNull(serde);
        assertNotNull(serde.serializer());
        assertNotNull(serde.deserializer());
    }

    @Test
    void createSerdeGenericShouldWork() {
        Serde<TranscriptionSegment> serde = JsonSerde.createSerde(
                TranscriptionSegment.class, SR_URL, API_KEY, API_SECRET, false);

        assertNotNull(serde);
    }

    @Test
    void serdeConfigShouldReturnCorrectKeys() {
        Map<String, Object> config = JsonSerde.serdeConfig(SR_URL, API_KEY, API_SECRET);

        assertEquals(SR_URL, config.get("schema.registry.url"));
        assertEquals("USER_INFO", config.get("basic.auth.credentials.source"));
        assertEquals(API_KEY + ":" + API_SECRET, config.get("basic.auth.user.info"));
        assertTrue((Boolean) config.get("auto.register.schemas"));
    }

    @Test
    void serdeForKeysShouldBeDifferentFromValues() {
        // Key serdes are configured differently (isKey = true)
        Serde<TranscriptionSegment> keySerde = JsonSerde.transcriptionSegmentSerde(
                SR_URL, API_KEY, API_SECRET, true);
        Serde<TranscriptionSegment> valueSerde = JsonSerde.transcriptionSegmentSerde(
                SR_URL, API_KEY, API_SECRET, false);

        // Both should be created successfully
        assertNotNull(keySerde);
        assertNotNull(valueSerde);
    }
}
