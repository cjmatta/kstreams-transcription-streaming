package com.confluent.demo.transcription.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Represents a single segment of a transcription session.
 * This is the Kafka message value for the transcription-segments topic.
 *
 * @param sessionId    Unique identifier for the transcription session (e.g., "hamlet-001")
 * @param segmentIndex Zero-based index of this segment within the session
 * @param text         The text content of this segment
 * @param timestamp    Unix timestamp (milliseconds) when this segment was produced
 * @param textSource   Name of the source text (e.g., "hamlet", "alice")
 */
public record TranscriptionSegment(
    @JsonProperty("sessionId") String sessionId,
    @JsonProperty("segmentIndex") int segmentIndex,
    @JsonProperty("text") String text,
    @JsonProperty("timestamp") long timestamp,
    @JsonProperty("textSource") String textSource
) {
    /**
     * Creates a new TranscriptionSegment with the current timestamp.
     */
    public static TranscriptionSegment create(String sessionId, int segmentIndex, String text, String textSource) {
        return new TranscriptionSegment(sessionId, segmentIndex, text, System.currentTimeMillis(), textSource);
    }
}
