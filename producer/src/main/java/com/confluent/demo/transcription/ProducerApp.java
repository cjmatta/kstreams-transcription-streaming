package com.confluent.demo.transcription;

import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

/**
 * Main application for producing transcription segments to Kafka.
 * Streams public domain texts as simulated real-time transcriptions.
 */
@Command(name = "producer", mixinStandardHelpOptions = true, version = "1.0",
        description = "Produces transcription segments from public domain texts to Kafka")
public class ProducerApp implements Callable<Integer> {

    private static final Logger log = LoggerFactory.getLogger(ProducerApp.class);

    @Option(names = {"-s", "--sessions"}, defaultValue = "6",
            description = "Number of concurrent sessions to stream (default: ${DEFAULT-VALUE})")
    private int sessions;

    @Option(names = {"-d", "--delay"}, defaultValue = "750",
            description = "Delay in milliseconds between segments (default: ${DEFAULT-VALUE})")
    private long delayMs;

    @Option(names = {"-t", "--texts"},
            description = "Specific texts to stream (comma-separated). Options: hamlet, alice, gatsby, pride, odyssey, frankenstein. " +
                    "If not specified, texts are auto-assigned round-robin.")
    private String texts;

    private final CountDownLatch shutdownLatch = new CountDownLatch(1);

    public static void main(String[] args) {
        int exitCode = new CommandLine(new ProducerApp()).execute(args);
        System.exit(exitCode);
    }

    @Override
    public Integer call() {
        log.info("Starting TranscriptionProducer with {} sessions, {}ms delay", sessions, delayMs);

        List<String> textList = resolveTexts();
        log.info("Streaming texts: {}", textList);

        try (TranscriptionProducer producer = new TranscriptionProducer(delayMs)) {
            // Register shutdown hook for graceful Ctrl+C handling
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutdown signal received, stopping producer...");
                producer.shutdown();
                shutdownLatch.countDown();
            }));

            // Start all sessions
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int i = 0; i < sessions; i++) {
                String resourcePath = textList.get(i % textList.size());
                String sessionId = generateSessionId(resourcePath, i);

                log.info("Starting session {} with text {}", sessionId, resourcePath);
                futures.add(producer.startStreaming(sessionId, resourcePath));
            }

            // Wait for all sessions to complete
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

            log.info("All sessions completed");
            return 0;

        } catch (Exception e) {
            log.error("Producer failed: {}", e.getMessage(), e);
            return 1;
        }
    }

    /**
     * Resolves which texts to stream based on --texts option or defaults to all available.
     */
    private List<String> resolveTexts() {
        if (texts != null && !texts.isBlank()) {
            List<String> resolved = new ArrayList<>();
            for (String textName : texts.split(",")) {
                String trimmed = textName.trim().toLowerCase();
                String resourcePath = "texts/" + trimmed + ".txt";
                resolved.add(resourcePath);
            }
            return resolved;
        }
        return TextParser.getAvailableTexts();
    }

    /**
     * Generates a session ID in the format {text-name}-{3-digit-sequence}.
     * Example: hamlet-001, alice-002
     */
    private String generateSessionId(String resourcePath, int index) {
        String textName = TextParser.getTextSourceName(resourcePath);
        return String.format("%s-%03d", textName, index + 1);
    }
}
