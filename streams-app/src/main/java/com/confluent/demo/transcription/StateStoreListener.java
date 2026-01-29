package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Polls the Kafka Streams state store for changes and broadcasts updates to SSE clients.
 *
 * This listener periodically checks the state store for sessions that have active SSE
 * clients connected. When it detects a change (via lastUpdated timestamp), it broadcasts
 * the updated state to all connected clients via the SseManager.
 *
 * Thread-safe for concurrent access. Uses a single scheduled executor thread for polling.
 */
public class StateStoreListener {

    private static final Logger log = LoggerFactory.getLogger(StateStoreListener.class);

    /**
     * Default polling interval in milliseconds.
     */
    public static final long DEFAULT_POLL_INTERVAL_MS = 100;

    private final InteractiveQueriesService queryService;
    private final SseManager sseManager;
    private final long pollIntervalMs;

    /**
     * Tracks the last seen lastUpdated timestamp for each session.
     * Used to detect new segments by comparing with current state.
     */
    private final Map<String, Long> lastSeenTimestamps = new ConcurrentHashMap<>();

    private final ScheduledExecutorService executor;
    private ScheduledFuture<?> pollFuture;
    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * Creates a new StateStoreListener with default polling interval (100ms).
     *
     * @param queryService The InteractiveQueriesService for state store access
     * @param sseManager   The SseManager for broadcasting updates
     */
    public StateStoreListener(InteractiveQueriesService queryService, SseManager sseManager) {
        this(queryService, sseManager, DEFAULT_POLL_INTERVAL_MS);
    }

    /**
     * Creates a new StateStoreListener with a custom polling interval.
     *
     * @param queryService   The InteractiveQueriesService for state store access
     * @param sseManager     The SseManager for broadcasting updates
     * @param pollIntervalMs The polling interval in milliseconds
     */
    public StateStoreListener(InteractiveQueriesService queryService, SseManager sseManager, long pollIntervalMs) {
        this.queryService = queryService;
        this.sseManager = sseManager;
        this.pollIntervalMs = pollIntervalMs;
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "state-store-listener");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Starts the polling loop.
     *
     * If already running, this method does nothing.
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            log.info("Starting StateStoreListener with {}ms poll interval", pollIntervalMs);
            pollFuture = executor.scheduleAtFixedRate(
                    this::pollForChanges,
                    0,
                    pollIntervalMs,
                    TimeUnit.MILLISECONDS
            );
        } else {
            log.debug("StateStoreListener already running");
        }
    }

    /**
     * Stops the polling loop.
     *
     * Waits up to 1 second for the current poll to complete.
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            log.info("Stopping StateStoreListener");
            if (pollFuture != null) {
                pollFuture.cancel(false);
            }
            lastSeenTimestamps.clear();
        }
    }

    /**
     * Shuts down the listener and its executor.
     *
     * This should be called when the application is shutting down.
     * After calling this method, the listener cannot be restarted.
     */
    public void shutdown() {
        stop();
        executor.shutdown();
        try {
            if (!executor.awaitTermination(1, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("StateStoreListener shutdown complete");
    }

    /**
     * Returns whether the listener is currently running.
     *
     * @return true if polling is active
     */
    public boolean isRunning() {
        return running.get();
    }

    /**
     * Polls the state store for changes to sessions with active SSE clients.
     *
     * For each session with connected clients:
     * 1. Query the state store for current state
     * 2. Compare lastUpdated with previously seen value
     * 3. If changed, broadcast the new state to SSE clients
     */
    private void pollForChanges() {
        if (!queryService.isReady()) {
            log.trace("State store not ready, skipping poll");
            return;
        }

        Set<String> activeSessions = sseManager.getActiveSessionIds();
        if (activeSessions.isEmpty()) {
            // No clients connected, nothing to poll
            return;
        }

        log.trace("Polling {} active sessions", activeSessions.size());

        for (String sessionId : activeSessions) {
            try {
                checkSessionForUpdates(sessionId);
            } catch (Exception e) {
                log.warn("Error polling session {}: {}", sessionId, e.getMessage());
            }
        }

        // Clean up timestamps for sessions that no longer have clients
        lastSeenTimestamps.keySet().removeIf(sessionId -> !activeSessions.contains(sessionId));
    }

    /**
     * Checks a single session for updates and broadcasts if changed.
     * If the session has moved to another instance (due to rebalance),
     * sends a redirect to all connected clients.
     *
     * @param sessionId The session ID to check
     */
    private void checkSessionForUpdates(String sessionId) {
        // First check if we still own this session
        if (!queryService.isLocal(sessionId)) {
            // Session has moved to another instance - redirect clients
            var owner = queryService.getInstanceForKey(sessionId);
            if (owner != null) {
                String redirectUrl = String.format("http://%s:%d/api/sessions/%s/stream",
                        owner.host(), owner.port(), sessionId);
                log.info("Session {} moved to {}:{}, redirecting clients", sessionId, owner.host(), owner.port());
                sseManager.broadcastRedirect(sessionId, redirectUrl);
                lastSeenTimestamps.remove(sessionId);
            }
            return;
        }

        Optional<TranscriptionState> stateOpt = queryService.getTranscription(sessionId);

        if (stateOpt.isEmpty()) {
            // Session doesn't exist yet in state store
            log.trace("Session {} not found in state store", sessionId);
            return;
        }

        TranscriptionState state = stateOpt.get();
        Long lastSeen = lastSeenTimestamps.get(sessionId);

        if (lastSeen == null || state.lastUpdated() > lastSeen) {
            // New or updated state - broadcast to clients
            log.debug("Session {} updated: {} segments, lastUpdated={}",
                    sessionId, state.segmentCount(), state.lastUpdated());

            lastSeenTimestamps.put(sessionId, state.lastUpdated());
            sseManager.broadcast(sessionId, state);
        }
    }

    /**
     * Clears the cached timestamp for a session.
     *
     * Useful when a client first connects and needs the current state
     * to be broadcast immediately.
     *
     * @param sessionId The session ID to clear
     */
    public void clearCachedTimestamp(String sessionId) {
        lastSeenTimestamps.remove(sessionId);
    }

    /**
     * Returns the number of sessions currently being tracked.
     *
     * @return Number of sessions with cached timestamps
     */
    public int getTrackedSessionCount() {
        return lastSeenTimestamps.size();
    }
}
