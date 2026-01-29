package com.confluent.demo.transcription.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.io.IOException;

/**
 * A generic JSON Serde using Jackson for serialization/deserialization.
 * This is used for the KTable state store values.
 *
 * @param <T> The type to serialize/deserialize
 */
public class JsonSerde<T> implements Serde<T> {

    private final ObjectMapper objectMapper;
    private final Class<T> type;

    public JsonSerde(Class<T> type) {
        this.objectMapper = new ObjectMapper();
        this.type = type;
    }

    public JsonSerde(Class<T> type, ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
        this.type = type;
    }

    @Override
    public Serializer<T> serializer() {
        return new JsonSerializer();
    }

    @Override
    public Deserializer<T> deserializer() {
        return new JsonDeserializer();
    }

    private class JsonSerializer implements Serializer<T> {
        @Override
        public byte[] serialize(String topic, T data) {
            if (data == null) {
                return null;
            }
            try {
                return objectMapper.writeValueAsBytes(data);
            } catch (JsonProcessingException e) {
                throw new RuntimeException("Failed to serialize " + type.getSimpleName(), e);
            }
        }
    }

    private class JsonDeserializer implements Deserializer<T> {
        @Override
        public T deserialize(String topic, byte[] data) {
            if (data == null || data.length == 0) {
                return null;
            }
            try {
                return objectMapper.readValue(data, type);
            } catch (IOException e) {
                throw new RuntimeException("Failed to deserialize " + type.getSimpleName(), e);
            }
        }
    }

    /**
     * Creates a Serde for TranscriptionSegment.
     */
    public static JsonSerde<TranscriptionSegment> transcriptionSegmentSerde() {
        return new JsonSerde<>(TranscriptionSegment.class);
    }

    /**
     * Creates a Serde for TranscriptionState.
     */
    public static JsonSerde<TranscriptionState> transcriptionStateSerde() {
        return new JsonSerde<>(TranscriptionState.class);
    }
}
