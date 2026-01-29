package com.confluent.demo.transcription;

import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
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

    private final int port;
    private final InteractiveQueriesService queriesService;
    private Javalin app;

    /**
     * Creates a new RestServer.
     *
     * @param port           The HTTP port to listen on
     * @param queriesService The Interactive Queries service for state store access
     */
    public RestServer(int port, InteractiveQueriesService queriesService) {
        this.port = port;
        this.queriesService = queriesService;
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
     * - GET /api/sessions/{sessionId}/stream - SSE stream (TODO: Phase 6)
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
}
