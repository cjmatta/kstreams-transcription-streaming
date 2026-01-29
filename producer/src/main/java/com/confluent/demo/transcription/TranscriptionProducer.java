package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionSegment;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Produces transcription segments to Kafka from public domain texts.
 * Supports concurrent sessions with configurable delay between segments.
 */
public class TranscriptionProducer implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(TranscriptionProducer.class);
    private static final String TOPIC = "transcription-segments";

    private final KafkaProducer<String, TranscriptionSegment> producer;
    private final ExecutorService executor;
    private final long segmentDelayMs;
    private final AtomicBoolean running;

    /**
     * Creates a new TranscriptionProducer with the specified delay between segments.
     *
     * @param segmentDelayMs delay in milliseconds between producing segments (default 750)
     */
    public TranscriptionProducer(long segmentDelayMs) {
        this.segmentDelayMs = segmentDelayMs;
        this.running = new AtomicBoolean(true);
        this.executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r);
            t.setDaemon(true);
            t.setName("transcription-producer-" + t.getId());
            return t;
        });
        this.producer = createProducer();
        log.info("TranscriptionProducer initialized with {}ms delay between segments", segmentDelayMs);
    }

    /**
     * Creates a new TranscriptionProducer with default 750ms delay.
     */
    public TranscriptionProducer() {
        this(750);
    }

    /**
     * Starts streaming a text file to Kafka asynchronously.
     * Returns immediately; streaming happens in background thread.
     *
     * @param sessionId    unique session identifier (e.g., "hamlet-001")
     * @param resourcePath path to the text resource (e.g., "texts/hamlet.txt")
     * @return CompletableFuture that completes when streaming finishes or is interrupted
     */
    public CompletableFuture<Void> startStreaming(String sessionId, String resourcePath) {
        return CompletableFuture.runAsync(() -> streamText(sessionId, resourcePath), executor);
    }

    /**
     * Streams a text file to Kafka, producing segments with configured delay.
     * Blocks until complete or interrupted via shutdown.
     *
     * @param sessionId    unique session identifier
     * @param resourcePath path to the text resource
     */
    public void streamText(String sessionId, String resourcePath) {
        String textSource = TextParser.getTextSourceName(resourcePath);
        log.info("Starting streaming session {} from {}", sessionId, resourcePath);

        try {
            List<String> segments = TextParser.loadAndParse(resourcePath);
            log.info("Loaded {} segments for session {}", segments.size(), sessionId);

            for (int i = 0; i < segments.size() && running.get(); i++) {
                String segmentText = segments.get(i);
                TranscriptionSegment segment = TranscriptionSegment.create(
                        sessionId, i, segmentText, textSource);

                ProducerRecord<String, TranscriptionSegment> record =
                        new ProducerRecord<>(TOPIC, sessionId, segment);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        log.error("Failed to send segment {} for session {}: {}",
                                segment.segmentIndex(), sessionId, exception.getMessage());
                    } else {
                        log.debug("Sent segment {} for session {} to partition {} offset {}",
                                segment.segmentIndex(), sessionId,
                                metadata.partition(), metadata.offset());
                    }
                });

                if (i < segments.size() - 1 && running.get()) {
                    try {
                        Thread.sleep(segmentDelayMs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        log.info("Streaming interrupted for session {}", sessionId);
                        break;
                    }
                }
            }

            producer.flush();
            log.info("Completed streaming session {} ({} segments)", sessionId, segments.size());

        } catch (IOException e) {
            log.error("Failed to load text for session {}: {}", sessionId, e.getMessage());
            throw new RuntimeException("Failed to load text: " + resourcePath, e);
        }
    }

    /**
     * Initiates graceful shutdown. Streaming sessions will complete their current segment
     * and then stop.
     */
    public void shutdown() {
        log.info("Shutting down TranscriptionProducer");
        running.set(false);
    }

    /**
     * Checks if the producer is still running (not shut down).
     */
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public void close() {
        shutdown();
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        producer.close();
        log.info("TranscriptionProducer closed");
    }

    private KafkaProducer<String, TranscriptionSegment> createProducer() {
        Properties props = KafkaConfig.getBaseKafkaProperties();
        Properties srProps = KafkaConfig.getSchemaRegistryProperties();
        props.putAll(srProps);

        // Producer-specific configuration
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaJsonSchemaSerializer.class.getName());
        props.put(KafkaJsonSchemaSerializerConfig.AUTO_REGISTER_SCHEMAS, true);

        // Performance tuning
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);

        // Disable idempotence - requires cluster-level IdempotentWrite ACL which demo API key may not have
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);

        return new KafkaProducer<>(props);
    }
}
