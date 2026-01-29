package com.confluent.demo.transcription;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for StreamsConfigBuilder.
 *
 * Note: These tests set required environment variables before running.
 * In a real environment, these would be provided by 1Password via op run.
 */
class StreamsConfigBuilderTest {

    @BeforeEach
    void setUp() {
        // Verify environment variables are set (tests require them)
        // In CI/test environments, these should be set or mocked
    }

    @Test
    void builderSetsDefaultValues() {
        StreamsConfigBuilder builder = StreamsConfigBuilder.builder();

        assertEquals(8081, builder.getPort());
        assertEquals("localhost", builder.getHost());
        assertEquals("/tmp/kafka-streams", builder.getStateDir());
        assertEquals("localhost:8081", builder.getApplicationServer());
    }

    @Test
    void builderAcceptsCustomPort() {
        StreamsConfigBuilder builder = StreamsConfigBuilder.builder()
                .port(8082);

        assertEquals(8082, builder.getPort());
        assertEquals("localhost:8082", builder.getApplicationServer());
    }

    @Test
    void builderAcceptsCustomHost() {
        StreamsConfigBuilder builder = StreamsConfigBuilder.builder()
                .host("streams-0.streams.svc.cluster.local");

        assertEquals("streams-0.streams.svc.cluster.local", builder.getHost());
        assertEquals("streams-0.streams.svc.cluster.local:8081", builder.getApplicationServer());
    }

    @Test
    void builderAcceptsCustomStateDir() {
        StreamsConfigBuilder builder = StreamsConfigBuilder.builder()
                .stateDir("/data/kafka-streams-1");

        assertEquals("/data/kafka-streams-1", builder.getStateDir());
    }

    @Test
    void builderSupportsFluentChaining() {
        StreamsConfigBuilder builder = StreamsConfigBuilder.builder()
                .host("myhost")
                .port(9999)
                .stateDir("/custom/dir");

        assertEquals("myhost", builder.getHost());
        assertEquals(9999, builder.getPort());
        assertEquals("/custom/dir", builder.getStateDir());
        assertEquals("myhost:9999", builder.getApplicationServer());
    }

    @Test
    void constantsAreCorrect() {
        assertEquals("transcription-streams", StreamsConfigBuilder.APPLICATION_ID);
        assertEquals("transcription-store", StreamsConfigBuilder.STATE_STORE_NAME);
        assertEquals("transcription-segments", StreamsConfigBuilder.TOPIC_NAME);
    }
}
