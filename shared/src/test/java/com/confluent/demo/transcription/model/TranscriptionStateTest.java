package com.confluent.demo.transcription.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TranscriptionStateTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void initialShouldCreateEmptyState() {
        var state = TranscriptionState.initial("hamlet-001", "hamlet");

        assertEquals("hamlet-001", state.sessionId());
        assertEquals("hamlet", state.textSource());
        assertEquals("", state.fullText());
        assertEquals(0, state.segmentCount());
        assertEquals(-1, state.lastSegmentIndex());
        assertTrue(state.lastUpdated() > 0);
    }

    @Test
    void addSegmentShouldAppendText() {
        var state = TranscriptionState.initial("hamlet-001", "hamlet");
        var segment1 = new TranscriptionSegment("hamlet-001", 0, "To be,", 1000L, "hamlet");
        var segment2 = new TranscriptionSegment("hamlet-001", 1, "or not to be,", 2000L, "hamlet");

        state = state.addSegment(segment1);
        assertEquals("To be,", state.fullText());
        assertEquals(1, state.segmentCount());
        assertEquals(0, state.lastSegmentIndex());
        assertEquals(1000L, state.lastUpdated());

        state = state.addSegment(segment2);
        assertEquals("To be, or not to be,", state.fullText());
        assertEquals(2, state.segmentCount());
        assertEquals(1, state.lastSegmentIndex());
        assertEquals(2000L, state.lastUpdated());
    }

    @Test
    void shouldSerializeToJson() throws Exception {
        var state = new TranscriptionState("hamlet-001", "hamlet", "To be, or not to be,", 2, 1, 1706500000000L);

        String json = objectMapper.writeValueAsString(state);

        assertTrue(json.contains("\"sessionId\":\"hamlet-001\""));
        assertTrue(json.contains("\"textSource\":\"hamlet\""));
        assertTrue(json.contains("\"fullText\":\"To be, or not to be,\""));
        assertTrue(json.contains("\"segmentCount\":2"));
        assertTrue(json.contains("\"lastSegmentIndex\":1"));
        assertTrue(json.contains("\"lastUpdated\":1706500000000"));
    }

    @Test
    void shouldDeserializeFromJson() throws Exception {
        String json = """
            {
                "sessionId": "alice-002",
                "textSource": "alice",
                "fullText": "Down the rabbit hole",
                "segmentCount": 3,
                "lastSegmentIndex": 2,
                "lastUpdated": 1706500001000
            }
            """;

        var state = objectMapper.readValue(json, TranscriptionState.class);

        assertEquals("alice-002", state.sessionId());
        assertEquals("alice", state.textSource());
        assertEquals("Down the rabbit hole", state.fullText());
        assertEquals(3, state.segmentCount());
        assertEquals(2, state.lastSegmentIndex());
        assertEquals(1706500001000L, state.lastUpdated());
    }

    @Test
    void addSegmentShouldBeImmutable() {
        var original = TranscriptionState.initial("test-001", "test");
        var segment = new TranscriptionSegment("test-001", 0, "Hello", 1000L, "test");

        var updated = original.addSegment(segment);

        // Original should be unchanged
        assertEquals("", original.fullText());
        assertEquals(0, original.segmentCount());

        // Updated should have the segment
        assertEquals("Hello", updated.fullText());
        assertEquals(1, updated.segmentCount());
    }
}
