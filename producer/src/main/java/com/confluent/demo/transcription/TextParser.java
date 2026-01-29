package com.confluent.demo.transcription;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Utility class for parsing public domain texts into sentence segments.
 * Handles common abbreviations and edge cases in sentence detection.
 */
public class TextParser {

    // Common abbreviations that shouldn't end a sentence
    private static final List<String> ABBREVIATIONS = List.of(
            "Mr", "Mrs", "Ms", "Dr", "Prof", "Sr", "Jr",
            "St", "Lt", "Gen", "Col", "Capt", "Sgt",
            "Rev", "Hon", "Gov", "Pres",
            "vs", "etc", "e.g", "i.e", "viz",
            "Vol", "Ch", "p", "pp", "Fig", "No"
    );

    // Pattern to detect sentence endings: period, exclamation, or question mark
    // followed by whitespace and an uppercase letter (or end of string)
    private static final Pattern SENTENCE_END_PATTERN = Pattern.compile(
            "([.!?])(?=\\s+[A-Z\"]|\\s*$)"
    );

    /**
     * Loads a text file from the classpath resources.
     *
     * @param resourcePath path to the resource (e.g., "texts/hamlet.txt")
     * @return the full text content
     * @throws IOException if the resource cannot be read
     */
    public static String loadTextFromResource(String resourcePath) throws IOException {
        try (InputStream is = TextParser.class.getClassLoader().getResourceAsStream(resourcePath)) {
            if (is == null) {
                throw new IOException("Resource not found: " + resourcePath);
            }
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
                StringBuilder content = new StringBuilder();
                String line;
                while ((line = reader.readLine()) != null) {
                    content.append(line).append(" ");
                }
                return content.toString().trim();
            }
        }
    }

    /**
     * Parses text into a list of sentence segments.
     * Handles abbreviations like Mr., Mrs., Dr. to avoid false sentence breaks.
     *
     * @param text the full text to parse
     * @return list of sentence segments
     */
    public static List<String> parseIntoSegments(String text) {
        if (text == null || text.isBlank()) {
            return List.of();
        }

        // Normalize whitespace: collapse multiple spaces/newlines into single space
        String normalizedText = text.replaceAll("\\s+", " ").trim();

        // Protect abbreviations by replacing their periods with a placeholder
        String protectedText = protectAbbreviations(normalizedText);

        // Split on sentence-ending punctuation
        List<String> segments = new ArrayList<>();
        Matcher matcher = SENTENCE_END_PATTERN.matcher(protectedText);

        int lastEnd = 0;
        while (matcher.find()) {
            int endPos = matcher.end();
            String segment = protectedText.substring(lastEnd, endPos).trim();
            if (!segment.isEmpty()) {
                // Restore abbreviation periods
                segment = restoreAbbreviations(segment);
                segments.add(segment);
            }
            lastEnd = endPos;
        }

        // Add any remaining text
        if (lastEnd < protectedText.length()) {
            String remaining = protectedText.substring(lastEnd).trim();
            if (!remaining.isEmpty()) {
                remaining = restoreAbbreviations(remaining);
                segments.add(remaining);
            }
        }

        // Filter out very short segments (likely headers or artifacts)
        return segments.stream()
                .filter(s -> s.length() > 3)
                .toList();
    }

    /**
     * Convenience method to load and parse a text file in one step.
     *
     * @param resourcePath path to the resource (e.g., "texts/hamlet.txt")
     * @return list of sentence segments
     * @throws IOException if the resource cannot be read
     */
    public static List<String> loadAndParse(String resourcePath) throws IOException {
        String text = loadTextFromResource(resourcePath);
        return parseIntoSegments(text);
    }

    /**
     * Gets the text source name from a resource path.
     * Example: "texts/hamlet.txt" -> "hamlet"
     *
     * @param resourcePath the resource path
     * @return the text source name without extension
     */
    public static String getTextSourceName(String resourcePath) {
        String filename = resourcePath;
        int lastSlash = filename.lastIndexOf('/');
        if (lastSlash >= 0) {
            filename = filename.substring(lastSlash + 1);
        }
        int lastDot = filename.lastIndexOf('.');
        if (lastDot >= 0) {
            filename = filename.substring(0, lastDot);
        }
        return filename;
    }

    /**
     * Lists all available text resources.
     *
     * @return list of resource paths
     */
    public static List<String> getAvailableTexts() {
        return List.of(
                "texts/hamlet.txt",
                "texts/alice.txt",
                "texts/gatsby.txt",
                "texts/pride.txt",
                "texts/odyssey.txt",
                "texts/frankenstein.txt"
        );
    }

    // Placeholder character for protected periods (unlikely to appear in text)
    private static final String PERIOD_PLACEHOLDER = "\u0000";

    private static String protectAbbreviations(String text) {
        String result = text;
        for (String abbrev : ABBREVIATIONS) {
            // Match abbreviation followed by period and space/end
            String pattern = "\\b" + Pattern.quote(abbrev) + "\\.";
            String replacement = abbrev + PERIOD_PLACEHOLDER;
            result = result.replaceAll(pattern, replacement);
        }
        return result;
    }

    private static String restoreAbbreviations(String text) {
        return text.replace(PERIOD_PLACEHOLDER, ".");
    }
}
