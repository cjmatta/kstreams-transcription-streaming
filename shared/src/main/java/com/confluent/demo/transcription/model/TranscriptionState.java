package com.confluent.demo.transcription.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Represents the aggregated state of a transcription session.
 * This is the value stored in the KTable state store.
 *
 * @param sessionId        Unique identifier for the transcription session
 * @param textSource       Name of the source text (e.g., "hamlet", "alice")
 * @param fullText         Concatenated text of all segments received so far
 * @param segmentCount     Total number of segments received
 * @param lastSegmentIndex Index of the most recently received segment
 * @param lastUpdated      Unix timestamp (milliseconds) of the last update
 */
public record TranscriptionState(
    @JsonProperty("sessionId") String sessionId,
    @JsonProperty("textSource") String textSource,
    @JsonProperty("fullText") String fullText,
    @JsonProperty("segmentCount") int segmentCount,
    @JsonProperty("lastSegmentIndex") int lastSegmentIndex,
    @JsonProperty("lastUpdated") long lastUpdated
) {
    /**
     * Creates an initial empty state for a new session.
     */
    public static TranscriptionState initial(String sessionId, String textSource) {
        return new TranscriptionState(sessionId, textSource, "", 0, -1, System.currentTimeMillis());
    }

    /**
     * Returns a new TranscriptionState with the given segment appended.
     * Segments are appended with a space separator.
     *
     * @param segment The segment to add
     * @return A new TranscriptionState with the segment included
     */
    public TranscriptionState addSegment(TranscriptionSegment segment) {
        String newText = fullText.isEmpty() ? segment.text() : fullText + " " + segment.text();
        return new TranscriptionState(
            sessionId,
            textSource,
            newText,
            segmentCount + 1,
            segment.segmentIndex(),
            segment.timestamp()
        );
    }
}
