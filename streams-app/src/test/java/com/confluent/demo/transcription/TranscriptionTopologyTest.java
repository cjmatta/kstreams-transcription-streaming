package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionSegment;
import com.confluent.demo.transcription.model.TranscriptionState;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for TranscriptionTopology using TopologyTestDriver.
 * These tests run without a Kafka cluster or Schema Registry.
 */
class TranscriptionTopologyTest {

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, TranscriptionSegment> inputTopic;
    private KeyValueStore<String, TranscriptionState> stateStore;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        // Build topology using test-compatible method
        Topology topology = buildTestTopology();

        // Configure test driver
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());

        testDriver = new TopologyTestDriver(topology, props);

        // Create input topic
        Serde<String> keySerde = Serdes.String();
        Serde<TranscriptionSegment> segmentSerde = createTestSegmentSerde();

        inputTopic = testDriver.createInputTopic(
                StreamsConfigBuilder.TOPIC_NAME,
                keySerde.serializer(),
                segmentSerde.serializer()
        );

        // Get state store
        stateStore = testDriver.getKeyValueStore(StreamsConfigBuilder.STATE_STORE_NAME);
    }

    @AfterEach
    void tearDown() {
        if (testDriver != null) {
            testDriver.close();
        }
    }

    @Test
    void aggregatesFirstSegmentCorrectly() {
        String sessionId = "hamlet-001";
        TranscriptionSegment segment = TranscriptionSegment.create(
                sessionId, 0, "To be, or not to be,", "hamlet");

        inputTopic.pipeInput(sessionId, segment);

        TranscriptionState state = stateStore.get(sessionId);
        assertNotNull(state);
        assertEquals(sessionId, state.sessionId());
        assertEquals("hamlet", state.textSource());
        assertEquals("To be, or not to be,", state.fullText());
        assertEquals(1, state.segmentCount());
        assertEquals(0, state.lastSegmentIndex());
    }

    @Test
    void aggregatesMultipleSegments() {
        String sessionId = "hamlet-001";
        TranscriptionSegment seg1 = TranscriptionSegment.create(
                sessionId, 0, "To be, or not to be,", "hamlet");
        TranscriptionSegment seg2 = TranscriptionSegment.create(
                sessionId, 1, "that is the question:", "hamlet");
        TranscriptionSegment seg3 = TranscriptionSegment.create(
                sessionId, 2, "Whether 'tis nobler", "hamlet");

        inputTopic.pipeInput(sessionId, seg1);
        inputTopic.pipeInput(sessionId, seg2);
        inputTopic.pipeInput(sessionId, seg3);

        TranscriptionState state = stateStore.get(sessionId);
        assertNotNull(state);
        assertEquals("To be, or not to be, that is the question: Whether 'tis nobler",
                state.fullText());
        assertEquals(3, state.segmentCount());
        assertEquals(2, state.lastSegmentIndex());
    }

    @Test
    void maintainsSeparateSessionStates() {
        TranscriptionSegment hamletSeg = TranscriptionSegment.create(
                "hamlet-001", 0, "To be, or not to be,", "hamlet");
        TranscriptionSegment aliceSeg = TranscriptionSegment.create(
                "alice-002", 0, "Down, down, down.", "alice");

        inputTopic.pipeInput("hamlet-001", hamletSeg);
        inputTopic.pipeInput("alice-002", aliceSeg);

        TranscriptionState hamletState = stateStore.get("hamlet-001");
        TranscriptionState aliceState = stateStore.get("alice-002");

        assertNotNull(hamletState);
        assertNotNull(aliceState);
        assertEquals("hamlet", hamletState.textSource());
        assertEquals("alice", aliceState.textSource());
        assertEquals("To be, or not to be,", hamletState.fullText());
        assertEquals("Down, down, down.", aliceState.fullText());
    }

    @Test
    void returnsNullForNonExistentSession() {
        TranscriptionState state = stateStore.get("nonexistent-999");
        assertNull(state);
    }

    /**
     * Builds a test-compatible topology using Jackson Serdes instead of Schema Registry Serdes.
     * This allows testing without a running Schema Registry.
     */
    private Topology buildTestTopology() {
        StreamsBuilder builder = new StreamsBuilder();

        Serde<String> keySerde = Serdes.String();
        Serde<TranscriptionSegment> segmentSerde = createTestSegmentSerde();
        Serde<TranscriptionState> stateSerde = createTestStateSerde();

        builder.stream(StreamsConfigBuilder.TOPIC_NAME,
                        org.apache.kafka.streams.kstream.Consumed.with(keySerde, segmentSerde))
                .groupByKey()
                .aggregate(
                        () -> null,
                        (sessionId, segment, currentState) -> {
                            if (currentState == null) {
                                return TranscriptionState.initial(sessionId, segment.textSource())
                                        .addSegment(segment);
                            }
                            return currentState.addSegment(segment);
                        },
                        org.apache.kafka.streams.kstream.Materialized
                                .<String, TranscriptionState>as(
                                        org.apache.kafka.streams.state.Stores.persistentKeyValueStore(
                                                StreamsConfigBuilder.STATE_STORE_NAME))
                                .withKeySerde(keySerde)
                                .withValueSerde(stateSerde)
                );

        return builder.build();
    }

    /**
     * Creates a test Serde for TranscriptionSegment using Jackson (no Schema Registry).
     */
    private Serde<TranscriptionSegment> createTestSegmentSerde() {
        return Serdes.serdeFrom(
                (topic, data) -> {
                    try {
                        return objectMapper.writeValueAsBytes(data);
                    } catch (Exception e) {
                        throw new RuntimeException("Serialization error", e);
                    }
                },
                (topic, data) -> {
                    try {
                        return objectMapper.readValue(data, TranscriptionSegment.class);
                    } catch (Exception e) {
                        throw new RuntimeException("Deserialization error", e);
                    }
                }
        );
    }

    /**
     * Creates a test Serde for TranscriptionState using Jackson (no Schema Registry).
     */
    private Serde<TranscriptionState> createTestStateSerde() {
        return Serdes.serdeFrom(
                (topic, data) -> {
                    try {
                        return data == null ? null : objectMapper.writeValueAsBytes(data);
                    } catch (Exception e) {
                        throw new RuntimeException("Serialization error", e);
                    }
                },
                (topic, data) -> {
                    try {
                        return data == null ? null : objectMapper.readValue(data, TranscriptionState.class);
                    } catch (Exception e) {
                        throw new RuntimeException("Deserialization error", e);
                    }
                }
        );
    }
}
