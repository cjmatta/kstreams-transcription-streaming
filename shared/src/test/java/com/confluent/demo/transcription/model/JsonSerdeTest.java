package com.confluent.demo.transcription.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class JsonSerdeTest {

    @Test
    void transcriptionSegmentSerdeShouldRoundTrip() {
        var serde = JsonSerde.transcriptionSegmentSerde();
        var original = new TranscriptionSegment("hamlet-001", 0, "To be, or not to be,", 1706500000000L, "hamlet");

        byte[] bytes = serde.serializer().serialize("topic", original);
        var deserialized = serde.deserializer().deserialize("topic", bytes);

        assertEquals(original, deserialized);
    }

    @Test
    void transcriptionStateSerdeShouldRoundTrip() {
        var serde = JsonSerde.transcriptionStateSerde();
        var original = new TranscriptionState("hamlet-001", "hamlet", "To be, or not to be,", 2, 1, 1706500000000L);

        byte[] bytes = serde.serializer().serialize("topic", original);
        var deserialized = serde.deserializer().deserialize("topic", bytes);

        assertEquals(original, deserialized);
    }

    @Test
    void serializerShouldHandleNull() {
        var serde = JsonSerde.transcriptionSegmentSerde();

        byte[] bytes = serde.serializer().serialize("topic", null);

        assertNull(bytes);
    }

    @Test
    void deserializerShouldHandleNull() {
        var serde = JsonSerde.transcriptionSegmentSerde();

        var result = serde.deserializer().deserialize("topic", null);

        assertNull(result);
    }

    @Test
    void deserializerShouldHandleEmptyBytes() {
        var serde = JsonSerde.transcriptionSegmentSerde();

        var result = serde.deserializer().deserialize("topic", new byte[0]);

        assertNull(result);
    }

    @Test
    void serializerShouldProduceValidJson() {
        var serde = JsonSerde.transcriptionSegmentSerde();
        var segment = new TranscriptionSegment("test-001", 0, "Hello", 1000L, "test");

        byte[] bytes = serde.serializer().serialize("topic", segment);
        String json = new String(bytes);

        assertTrue(json.contains("\"sessionId\":\"test-001\""));
        assertTrue(json.contains("\"text\":\"Hello\""));
    }
}
