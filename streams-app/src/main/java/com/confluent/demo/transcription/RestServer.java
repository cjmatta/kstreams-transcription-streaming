package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionState;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import io.javalin.http.sse.SseClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * REST server for Interactive Queries and SSE endpoints.
 *
 * Provides HTTP endpoints for querying transcription state and streaming
 * updates to clients. Uses Javalin as the underlying web framework.
 */
public class RestServer {

    private static final Logger log = LoggerFactory.getLogger(RestServer.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private final int port;
    private final InteractiveQueriesService queriesService;
    private final SseManager sseManager;
    private final StateStoreListener stateStoreListener;
    private Javalin app;

    /**
     * Creates a new RestServer.
     *
     * @param port               The HTTP port to listen on
     * @param queriesService     The Interactive Queries service for state store access
     * @param sseManager         The SSE manager for client connection tracking
     * @param stateStoreListener The state store listener for broadcasting updates
     */
    public RestServer(int port, InteractiveQueriesService queriesService,
                      SseManager sseManager, StateStoreListener stateStoreListener) {
        this.port = port;
        this.queriesService = queriesService;
        this.sseManager = sseManager;
        this.stateStoreListener = stateStoreListener;
    }

    /**
     * Starts the REST server.
     *
     * Configures Javalin with CORS for local development and registers
     * all API endpoints.
     */
    public void start() {
        log.info("Starting REST server on port {}", port);

        app = Javalin.create(config -> {
            // Enable CORS for local development
            config.bundledPlugins.enableCors(cors -> {
                cors.addRule(rule -> {
                    rule.anyHost();
                    rule.allowCredentials = true;
                });
            });

            // Serve static files from classpath /static/
            config.staticFiles.add(staticConfig -> {
                staticConfig.hostedPath = "/";
                staticConfig.directory = "/static";
                staticConfig.location = io.javalin.http.staticfiles.Location.CLASSPATH;
            });

            // Request logging
            config.requestLogger.http((ctx, ms) -> {
                log.debug("{} {} - {} ({}ms)",
                        ctx.method(), ctx.path(), ctx.status(), ms);
            });
        });

        // Register API endpoints
        registerEndpoints();

        // Start the server
        app.start(port);
        log.info("REST server started on http://localhost:{}", port);
    }

    /**
     * Stops the REST server gracefully.
     */
    public void stop() {
        if (app != null) {
            log.info("Stopping REST server...");
            app.stop();
            log.info("REST server stopped");
        }
    }

    /**
     * Registers all API endpoints.
     *
     * Endpoints:
     * - GET /api/health - Health check
     * - GET /api/instances - List all Streams instances with partition assignments
     * - GET /api/sessions - List all session IDs (locally-owned)
     * - GET /api/sessions/{sessionId} - Get session state (redirects to owner if remote)
     * - GET /api/sessions/{sessionId}/stream - SSE stream for live transcription updates
     */
    private void registerEndpoints() {
        log.debug("Registering API endpoints");

        // Root endpoint for basic connectivity test
        app.get("/", ctx -> ctx.result("Transcription Streaming Demo API"));

        // Health check endpoint
        app.get("/api/health", this::handleHealth);

        // Instances endpoint
        app.get("/api/instances", this::handleInstances);

        // Sessions endpoint
        app.get("/api/sessions", this::handleSessions);

        // Single session endpoint
        app.get("/api/sessions/{sessionId}", this::handleSession);

        // SSE stream endpoint for live transcription updates
        app.sse("/api/sessions/{sessionId}/stream", this::handleSessionStream);
    }

    /**
     * Handles GET /api/health requests.
     *
     * Returns a JSON response with status and instance information.
     * Returns 503 Service Unavailable if the streams app is not ready.
     */
    private void handleHealth(Context ctx) {
        var hostInfo = queriesService.getHostInfo();
        String instance = hostInfo.host() + ":" + hostInfo.port();

        if (!queriesService.isReady()) {
            log.warn("Health check failed: state store not ready");
            ctx.status(503);
            ctx.json(java.util.Map.of(
                    "status", "unavailable",
                    "instance", instance,
                    "reason", "State store not ready"
            ));
            return;
        }

        ctx.json(java.util.Map.of(
                "status", "ok",
                "instance", instance
        ));
    }

    /**
     * Handles GET /api/instances requests.
     *
     * Returns a list of all Kafka Streams instances with their host:port
     * and partition assignments.
     */
    private void handleInstances(Context ctx) {
        var instances = queriesService.getAllInstancesWithPartitions();

        var instanceList = instances.stream()
                .map(info -> java.util.Map.of(
                        "host", info.host(),
                        "port", info.port(),
                        "hostPort", info.hostPort(),
                        "partitions", info.partitions()
                ))
                .toList();

        ctx.json(java.util.Map.of("instances", instanceList));
    }

    /**
     * Handles GET /api/sessions requests.
     *
     * Returns a list of all session IDs from the local state store.
     * Note: For simplicity, this only returns locally-owned sessions.
     */
    private void handleSessions(Context ctx) {
        if (!queriesService.isReady()) {
            log.warn("Sessions request failed: state store not ready");
            ctx.status(503);
            ctx.json(java.util.Map.of(
                    "error", "State store not ready",
                    "sessions", java.util.List.of()
            ));
            return;
        }

        var sessionIds = queriesService.getAllSessionIds();
        ctx.json(java.util.Map.of("sessions", sessionIds));
    }

    /**
     * Handles GET /api/sessions/{sessionId} requests.
     *
     * Returns the TranscriptionState for the specified session as JSON.
     * If the session is owned by another instance, returns HTTP 307 redirect.
     * Returns 503 if state store is not ready, 404 if session not found.
     */
    private void handleSession(Context ctx) {
        String sessionId = ctx.pathParam("sessionId");

        if (!queriesService.isReady()) {
            log.warn("Session request failed: state store not ready");
            ctx.status(503);
            ctx.json(java.util.Map.of(
                    "error", "State store not ready",
                    "sessionId", sessionId
            ));
            return;
        }

        // Check if this session is owned by this instance
        if (!queriesService.isLocal(sessionId)) {
            // Redirect to the owning instance
            var owner = queriesService.getInstanceForKey(sessionId);
            String redirectUrl = String.format("http://%s:%d/api/sessions/%s",
                    owner.host(), owner.port(), sessionId);
            log.debug("Redirecting session {} request to {}", sessionId, redirectUrl);
            ctx.redirect(redirectUrl, HttpStatus.TEMPORARY_REDIRECT);
            return;
        }

        // Query local state store
        var stateOpt = queriesService.getTranscription(sessionId);
        if (stateOpt.isEmpty()) {
            log.debug("Session not found: {}", sessionId);
            ctx.status(404);
            ctx.json(java.util.Map.of(
                    "error", "Session not found",
                    "sessionId", sessionId
            ));
            return;
        }

        ctx.json(stateOpt.get());
    }

    /**
     * Handles GET /api/sessions/{sessionId}/stream SSE requests.
     *
     * Establishes a Server-Sent Events connection for live transcription updates.
     * If the session is owned by another instance, redirects the client.
     * On successful connection, sends the initial state and registers for updates.
     *
     * @param client The SSE client connection
     */
    private void handleSessionStream(SseClient client) {
        String sessionId = client.ctx().pathParam("sessionId");
        log.info("SSE stream request for session: {}", sessionId);

        // Check if state store is ready
        if (!queriesService.isReady()) {
            log.warn("SSE stream request failed: state store not ready for session {}", sessionId);
            client.sendEvent("error", "{\"error\": \"State store not ready\"}");
            client.close();
            return;
        }

        // Check if this session is owned by this instance
        if (!queriesService.isLocal(sessionId)) {
            // Redirect to the owning instance
            var owner = queriesService.getInstanceForKey(sessionId);
            String redirectUrl = String.format("http://%s:%d/api/sessions/%s/stream",
                    owner.host(), owner.port(), sessionId);
            log.debug("Redirecting SSE stream for session {} to {}", sessionId, redirectUrl);

            // Send redirect event and close - client must reconnect to correct instance
            String redirectJson = String.format("{\"redirect\": \"%s\"}", redirectUrl);
            client.sendEvent("redirect", redirectJson);
            client.close();
            return;
        }

        // Register the client for updates
        sseManager.addConnection(sessionId, client);

        // Clear cached timestamp to ensure immediate broadcast of current state
        stateStoreListener.clearCachedTimestamp(sessionId);

        // Send initial state as "connected" event
        var stateOpt = queriesService.getTranscription(sessionId);
        if (stateOpt.isPresent()) {
            try {
                String stateJson = objectMapper.writeValueAsString(stateOpt.get());
                client.sendEvent("connected", stateJson);
            } catch (JsonProcessingException e) {
                log.error("Failed to serialize initial state for session {}", sessionId, e);
            }
        } else {
            // Session doesn't exist yet, send waiting message
            client.sendEvent("connected", "{\"status\": \"waiting\", \"sessionId\": \"" + sessionId + "\"}");
        }

        // Set up disconnect handler
        client.onClose(() -> {
            log.info("SSE client disconnected from session {}", sessionId);
            sseManager.removeConnection(sessionId, client);
        });

        // Keep the connection alive
        client.keepAlive();
    }

    /**
     * Returns the port this server is running on.
     *
     * @return The HTTP port
     */
    public int getPort() {
        return port;
    }

    /**
     * Returns the underlying Javalin application instance.
     * Useful for testing or adding additional routes externally.
     *
     * @return The Javalin app instance, or null if not started
     */
    public Javalin getApp() {
        return app;
    }

    /**
     * Returns the Interactive Queries service.
     *
     * @return The queries service
     */
    public InteractiveQueriesService getQueriesService() {
        return queriesService;
    }

    /**
     * Returns the SSE manager.
     *
     * @return The SSE manager
     */
    public SseManager getSseManager() {
        return sseManager;
    }

    /**
     * Returns the state store listener.
     *
     * @return The state store listener
     */
    public StateStoreListener getStateStoreListener() {
        return stateStoreListener;
    }
}
