package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.JsonSerde;
import com.confluent.demo.transcription.model.TranscriptionSegment;
import com.confluent.demo.transcription.model.TranscriptionState;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds the Kafka Streams topology for transcription aggregation.
 *
 * Topology:
 * 1. Read from transcription-segments topic (key: sessionId, value: TranscriptionSegment)
 * 2. Group by key (sessionId)
 * 3. Aggregate into TranscriptionState (concatenate segment text)
 * 4. Materialize as transcription-store for Interactive Queries
 */
public final class TranscriptionTopology {

    private static final Logger log = LoggerFactory.getLogger(TranscriptionTopology.class);

    private TranscriptionTopology() {
        // Factory class
    }

    /**
     * Builds the transcription aggregation topology.
     *
     * @param schemaRegistryUrl Schema Registry URL for JSON Schema Serde
     * @param apiKey Schema Registry API key
     * @param apiSecret Schema Registry API secret
     * @return The constructed Kafka Streams Topology
     */
    public static Topology buildTopology(String schemaRegistryUrl, String apiKey, String apiSecret) {
        StreamsBuilder builder = new StreamsBuilder();

        // Create Serdes for segment (input) and state (aggregation result)
        Serde<String> keySerde = Serdes.String();
        Serde<TranscriptionSegment> segmentSerde = JsonSerde.transcriptionSegmentSerde(
                schemaRegistryUrl, apiKey, apiSecret, false);
        Serde<TranscriptionState> stateSerde = JsonSerde.transcriptionStateSerde(
                schemaRegistryUrl, apiKey, apiSecret, false);

        log.info("Building transcription topology: topic={}, store={}",
                StreamsConfigBuilder.TOPIC_NAME, StreamsConfigBuilder.STATE_STORE_NAME);

        // Read from transcription-segments topic
        builder.stream(StreamsConfigBuilder.TOPIC_NAME,
                        Consumed.with(keySerde, segmentSerde))

                // Group by key (sessionId) - already partitioned by sessionId
                .groupByKey()

                // Aggregate segments into TranscriptionState
                .aggregate(
                        // Initializer: create empty state (will get sessionId/textSource from first segment)
                        () -> null,

                        // Aggregator: add each segment to the state
                        (sessionId, segment, currentState) -> {
                            if (currentState == null) {
                                // First segment for this session - initialize state
                                log.info("New session started: {} (source: {})",
                                        sessionId, segment.textSource());
                                return TranscriptionState.initial(sessionId, segment.textSource())
                                        .addSegment(segment);
                            }
                            TranscriptionState newState = currentState.addSegment(segment);
                            if (newState.segmentCount() % 10 == 0) {
                                log.info("Session {} progress: {} segments, {} chars",
                                        sessionId, newState.segmentCount(), newState.fullText().length());
                            }
                            return newState;
                        },

                        // Materialized view configuration
                        Materialized.<String, TranscriptionState>as(
                                        Stores.persistentKeyValueStore(StreamsConfigBuilder.STATE_STORE_NAME))
                                .withKeySerde(keySerde)
                                .withValueSerde(stateSerde)
                );

        Topology topology = builder.build();
        log.debug("Topology description:\n{}", topology.describe());
        return topology;
    }
}
