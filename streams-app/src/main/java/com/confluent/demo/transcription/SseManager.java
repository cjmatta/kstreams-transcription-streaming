package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionState;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.javalin.http.sse.SseClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

/**
 * Manages Server-Sent Events (SSE) connections for transcription streaming.
 *
 * Tracks active SSE connections per session and provides methods to broadcast
 * transcription state updates to all clients watching a specific session.
 *
 * Thread-safe for concurrent access from multiple HTTP request threads.
 */
public class SseManager {

    private static final Logger log = LoggerFactory.getLogger(SseManager.class);

    private static final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * Map of session ID to set of active SSE clients watching that session.
     * Uses ConcurrentHashMap for thread-safe session tracking.
     * Uses CopyOnWriteArraySet for thread-safe client iteration during broadcast.
     */
    private final Map<String, Set<SseClient>> clientsBySession = new ConcurrentHashMap<>();

    /**
     * Registers an SSE client for a specific session.
     *
     * @param sessionId The session ID to watch
     * @param client    The SSE client to register
     */
    public void addConnection(String sessionId, SseClient client) {
        clientsBySession
                .computeIfAbsent(sessionId, k -> new CopyOnWriteArraySet<>())
                .add(client);
        log.info("SSE client connected for session {} (total clients for session: {})",
                sessionId, getClientCount(sessionId));
    }

    /**
     * Unregisters an SSE client from a specific session.
     *
     * @param sessionId The session ID the client was watching
     * @param client    The SSE client to remove
     */
    public void removeConnection(String sessionId, SseClient client) {
        Set<SseClient> clients = clientsBySession.get(sessionId);
        if (clients != null) {
            clients.remove(client);
            log.info("SSE client disconnected from session {} (remaining clients: {})",
                    sessionId, clients.size());

            // Clean up empty session entries to prevent memory leak
            if (clients.isEmpty()) {
                clientsBySession.remove(sessionId);
                log.debug("Removed empty client set for session {}", sessionId);
            }
        }
    }

    /**
     * Broadcasts a transcription state update to all clients watching a session.
     *
     * Sends the update as an SSE event with event type "update" and the
     * TranscriptionState serialized as JSON.
     *
     * @param sessionId The session ID to broadcast to
     * @param state     The transcription state to send
     */
    public void broadcast(String sessionId, TranscriptionState state) {
        Set<SseClient> clients = clientsBySession.get(sessionId);
        if (clients == null || clients.isEmpty()) {
            log.trace("No SSE clients for session {}, skipping broadcast", sessionId);
            return;
        }

        String json;
        try {
            json = objectMapper.writeValueAsString(state);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize TranscriptionState for session {}", sessionId, e);
            return;
        }

        log.debug("Broadcasting update to {} clients for session {}", clients.size(), sessionId);

        for (SseClient client : clients) {
            try {
                client.sendEvent("update", json);
            } catch (Exception e) {
                log.warn("Failed to send SSE event to client for session {}: {}",
                        sessionId, e.getMessage());
                // Client will be removed when onClose is triggered
            }
        }
    }

    /**
     * Broadcasts a redirect event to all clients watching a session.
     *
     * This is used when a partition rebalance moves the session to another instance.
     * Clients should close their connection and reconnect through the base instance
     * to get routed to the new owner.
     *
     * @param sessionId   The session ID to redirect
     * @param redirectUrl The URL of the new owner's SSE endpoint
     */
    public void broadcastRedirect(String sessionId, String redirectUrl) {
        Set<SseClient> clients = clientsBySession.get(sessionId);
        if (clients == null || clients.isEmpty()) {
            return;
        }

        String json = String.format("{\"redirect\": \"%s\"}", redirectUrl);
        log.info("Broadcasting redirect to {} clients for session {} -> {}",
                clients.size(), sessionId, redirectUrl);

        for (SseClient client : clients) {
            try {
                client.sendEvent("redirect", json);
                client.close();
            } catch (Exception e) {
                log.warn("Failed to send redirect to client for session {}: {}",
                        sessionId, e.getMessage());
            }
        }

        // Remove all clients for this session since we've redirected them
        clientsBySession.remove(sessionId);
    }

    /**
     * Returns the number of clients currently watching a session.
     *
     * @param sessionId The session ID to check
     * @return The number of connected clients
     */
    public int getClientCount(String sessionId) {
        Set<SseClient> clients = clientsBySession.get(sessionId);
        return clients != null ? clients.size() : 0;
    }

    /**
     * Returns the total number of active SSE connections across all sessions.
     *
     * @return Total number of connected clients
     */
    public int getTotalClientCount() {
        return clientsBySession.values().stream()
                .mapToInt(Set::size)
                .sum();
    }

    /**
     * Returns the number of sessions that have active SSE clients.
     *
     * @return Number of sessions with connected clients
     */
    public int getActiveSessionCount() {
        return clientsBySession.size();
    }

    /**
     * Returns all session IDs that currently have SSE clients connected.
     *
     * @return Set of session IDs with active connections
     */
    public Set<String> getActiveSessionIds() {
        return Set.copyOf(clientsBySession.keySet());
    }

    /**
     * Closes all SSE connections and clears the client registry.
     * Used during shutdown.
     */
    public void closeAll() {
        log.info("Closing all SSE connections ({} total across {} sessions)",
                getTotalClientCount(), getActiveSessionCount());
        clientsBySession.clear();
    }
}
