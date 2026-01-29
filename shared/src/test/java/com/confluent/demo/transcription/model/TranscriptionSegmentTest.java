package com.confluent.demo.transcription.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TranscriptionSegmentTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void shouldSerializeToJson() throws Exception {
        var segment = new TranscriptionSegment("hamlet-001", 0, "To be, or not to be,", 1706500000000L, "hamlet");

        String json = objectMapper.writeValueAsString(segment);

        assertTrue(json.contains("\"sessionId\":\"hamlet-001\""));
        assertTrue(json.contains("\"segmentIndex\":0"));
        assertTrue(json.contains("\"text\":\"To be, or not to be,\""));
        assertTrue(json.contains("\"timestamp\":1706500000000"));
        assertTrue(json.contains("\"textSource\":\"hamlet\""));
    }

    @Test
    void shouldDeserializeFromJson() throws Exception {
        String json = """
            {
                "sessionId": "alice-002",
                "segmentIndex": 5,
                "text": "Down the rabbit hole",
                "timestamp": 1706500001000,
                "textSource": "alice"
            }
            """;

        var segment = objectMapper.readValue(json, TranscriptionSegment.class);

        assertEquals("alice-002", segment.sessionId());
        assertEquals(5, segment.segmentIndex());
        assertEquals("Down the rabbit hole", segment.text());
        assertEquals(1706500001000L, segment.timestamp());
        assertEquals("alice", segment.textSource());
    }

    @Test
    void createShouldUseCurrentTimestamp() {
        long before = System.currentTimeMillis();
        var segment = TranscriptionSegment.create("test-001", 0, "Hello", "test");
        long after = System.currentTimeMillis();

        assertTrue(segment.timestamp() >= before);
        assertTrue(segment.timestamp() <= after);
    }
}
