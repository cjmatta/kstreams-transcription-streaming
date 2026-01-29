package com.confluent.demo.transcription;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.state.HostInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;

/**
 * Main application for the Kafka Streams transcription aggregator.
 *
 * Aggregates transcription segments into full transcription state
 * and materializes as a queryable state store for Interactive Queries.
 */
@Command(name = "streams-app", mixinStandardHelpOptions = true, version = "1.0",
        description = "Kafka Streams application for transcription aggregation with Interactive Queries")
public class StreamsApp implements Callable<Integer> {

    private static final Logger log = LoggerFactory.getLogger(StreamsApp.class);

    @Option(names = {"-p", "--port"}, defaultValue = "8081",
            description = "HTTP server port for REST/SSE and IQ discovery (default: ${DEFAULT-VALUE})")
    private int port;

    @Option(names = {"--host"}, defaultValue = "localhost",
            description = "Hostname for IQ discovery (default: ${DEFAULT-VALUE})")
    private String host;

    @Option(names = {"--state-dir"},
            description = "State directory for RocksDB. Defaults to /tmp/kafka-streams-{port}")
    private String stateDir;

    private final CountDownLatch shutdownLatch = new CountDownLatch(1);

    public static void main(String[] args) {
        int exitCode = new CommandLine(new StreamsApp()).execute(args);
        System.exit(exitCode);
    }

    @Override
    public Integer call() {
        // Default state directory based on port if not specified
        if (stateDir == null || stateDir.isBlank()) {
            stateDir = "/tmp/kafka-streams-" + port;
        }

        log.info("Starting Kafka Streams application on {}:{}", host, port);
        log.info("State directory: {}", stateDir);

        // Build configuration
        Properties config = StreamsConfigBuilder.builder()
                .host(host)
                .port(port)
                .stateDir(stateDir)
                .build();

        // Build topology
        String schemaRegistryUrl = KafkaConfig.getSchemaRegistryUrl();
        String schemaRegistryApiKey = KafkaConfig.getSchemaRegistryApiKey();
        String schemaRegistryApiSecret = KafkaConfig.getSchemaRegistryApiSecret();

        Topology topology = TranscriptionTopology.buildTopology(
                schemaRegistryUrl, schemaRegistryApiKey, schemaRegistryApiSecret);

        log.info("Topology:\n{}", topology.describe());

        // Create Kafka Streams instance
        KafkaStreams streams = new KafkaStreams(topology, config);

        // Add state listener for logging
        streams.setStateListener((newState, oldState) -> {
            log.info("Streams state changed: {} -> {}", oldState, newState);
            if (newState == KafkaStreams.State.ERROR) {
                log.error("Streams entered ERROR state, shutting down");
                shutdownLatch.countDown();
            }
        });

        // Add uncaught exception handler
        streams.setUncaughtExceptionHandler(exception -> {
            log.error("Uncaught exception in Streams thread", exception);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION;
        });

        // Create Interactive Queries service, SSE manager, and state store listener
        HostInfo hostInfo = new HostInfo(host, port);
        InteractiveQueriesService queriesService = new InteractiveQueriesService(streams, hostInfo);
        SseManager sseManager = new SseManager();
        StateStoreListener stateStoreListener = new StateStoreListener(queriesService, sseManager);

        // Create REST server with SSE support
        RestServer restServer = new RestServer(port, queriesService, sseManager, stateStoreListener);

        // Add shutdown hook for graceful Ctrl+C handling
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown signal received...");
            log.info("Stopping state store listener...");
            stateStoreListener.shutdown();
            log.info("Closing SSE connections...");
            sseManager.closeAll();
            log.info("Stopping REST server...");
            restServer.stop();
            log.info("Closing Kafka Streams...");
            streams.close();
            shutdownLatch.countDown();
        }));

        try {
            // Start the streams application
            streams.start();
            log.info("Kafka Streams started, application ID: {}", StreamsConfigBuilder.APPLICATION_ID);
            log.info("State store: {}", StreamsConfigBuilder.STATE_STORE_NAME);
            log.info("Topic: {}", StreamsConfigBuilder.TOPIC_NAME);

            // Start the REST server for Interactive Queries
            restServer.start();
            log.info("REST API available at http://{}:{}/api/", host, port);

            // Start the state store listener for SSE broadcasting
            stateStoreListener.start();
            log.info("State store listener started for SSE updates");

            // Block until shutdown
            shutdownLatch.await();
            log.info("Kafka Streams application stopped");
            return 0;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for shutdown");
            return 1;
        } catch (Exception e) {
            log.error("Failed to start Kafka Streams: {}", e.getMessage(), e);
            restServer.stop();
            return 1;
        }
    }
}
