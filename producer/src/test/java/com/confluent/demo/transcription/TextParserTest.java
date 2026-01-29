package com.confluent.demo.transcription;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TextParserTest {

    @Test
    void parseIntoSegments_simpleText_returnsSentences() {
        String text = "Hello world. This is a test. How are you?";
        List<String> segments = TextParser.parseIntoSegments(text);

        assertEquals(3, segments.size());
        assertEquals("Hello world.", segments.get(0));
        assertEquals("This is a test.", segments.get(1));
        assertEquals("How are you?", segments.get(2));
    }

    @Test
    void parseIntoSegments_withExclamation_handlesProperly() {
        String text = "What a wonderful day! The sun is shining. Amazing!";
        List<String> segments = TextParser.parseIntoSegments(text);

        assertEquals(3, segments.size());
        assertEquals("What a wonderful day!", segments.get(0));
        assertEquals("The sun is shining.", segments.get(1));
        assertEquals("Amazing!", segments.get(2));
    }

    @Test
    void parseIntoSegments_withAbbreviations_doesNotSplitOnThem() {
        String text = "Dr. Smith went to see Mr. Jones. They discussed Mrs. Brown.";
        List<String> segments = TextParser.parseIntoSegments(text);

        assertEquals(2, segments.size());
        assertEquals("Dr. Smith went to see Mr. Jones.", segments.get(0));
        assertEquals("They discussed Mrs. Brown.", segments.get(1));
    }

    @Test
    void parseIntoSegments_withMultipleAbbreviations_handlesCorrectly() {
        String text = "Prof. Williams and Dr. Lee met at St. Mary's. It was great.";
        List<String> segments = TextParser.parseIntoSegments(text);

        assertEquals(2, segments.size());
        assertTrue(segments.get(0).contains("Prof."));
        assertTrue(segments.get(0).contains("Dr."));
        assertTrue(segments.get(0).contains("St."));
    }

    @Test
    void parseIntoSegments_nullOrEmpty_returnsEmptyList() {
        assertTrue(TextParser.parseIntoSegments(null).isEmpty());
        assertTrue(TextParser.parseIntoSegments("").isEmpty());
        assertTrue(TextParser.parseIntoSegments("   ").isEmpty());
    }

    @Test
    void parseIntoSegments_withNewlines_normalizesWhitespace() {
        String text = "First sentence here.\n\nSecond sentence\nspans multiple lines. Third.";
        List<String> segments = TextParser.parseIntoSegments(text);

        assertEquals(3, segments.size());
        assertEquals("First sentence here.", segments.get(0));
        assertEquals("Second sentence spans multiple lines.", segments.get(1));
        assertEquals("Third.", segments.get(2));
    }

    @Test
    void parseIntoSegments_filtersShortSegments() {
        String text = "A. B. This is a proper sentence.";
        List<String> segments = TextParser.parseIntoSegments(text);

        // "A." and "B." should be filtered out (too short)
        assertEquals(1, segments.size());
        assertEquals("This is a proper sentence.", segments.get(0));
    }

    @Test
    void getTextSourceName_extractsNameCorrectly() {
        assertEquals("hamlet", TextParser.getTextSourceName("texts/hamlet.txt"));
        assertEquals("alice", TextParser.getTextSourceName("texts/alice.txt"));
        assertEquals("test", TextParser.getTextSourceName("test.txt"));
        assertEquals("noext", TextParser.getTextSourceName("noext"));
    }

    @Test
    void getAvailableTexts_returnsAllTexts() {
        List<String> texts = TextParser.getAvailableTexts();

        assertEquals(6, texts.size());
        assertTrue(texts.contains("texts/hamlet.txt"));
        assertTrue(texts.contains("texts/alice.txt"));
        assertTrue(texts.contains("texts/gatsby.txt"));
        assertTrue(texts.contains("texts/pride.txt"));
        assertTrue(texts.contains("texts/odyssey.txt"));
        assertTrue(texts.contains("texts/frankenstein.txt"));
    }

    @Test
    void loadTextFromResource_loadsHamlet_successfully() throws IOException {
        String text = TextParser.loadTextFromResource("texts/hamlet.txt");

        assertNotNull(text);
        assertFalse(text.isEmpty());
        assertTrue(text.contains("HAMLET"));
    }

    @Test
    void loadTextFromResource_invalidPath_throwsIOException() {
        assertThrows(IOException.class, () ->
            TextParser.loadTextFromResource("nonexistent.txt"));
    }

    @Test
    void loadAndParse_hamlet_producesReasonableSegments() throws IOException {
        List<String> segments = TextParser.loadAndParse("texts/hamlet.txt");

        assertNotNull(segments);
        assertFalse(segments.isEmpty());
        // Hamlet has many sentences, should be at least 100
        assertTrue(segments.size() > 100,
                "Expected more than 100 segments, got " + segments.size());
    }

    @Test
    void loadAndParse_alice_producesReasonableSegments() throws IOException {
        List<String> segments = TextParser.loadAndParse("texts/alice.txt");

        assertNotNull(segments);
        assertFalse(segments.isEmpty());
        // Alice in Wonderland has many sentences
        assertTrue(segments.size() > 100,
                "Expected more than 100 segments, got " + segments.size());
    }
}
