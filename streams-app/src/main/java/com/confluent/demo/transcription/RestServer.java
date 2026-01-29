package com.confluent.demo.transcription;

import io.javalin.Javalin;
import io.javalin.http.Context;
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
     * Endpoints will be implemented in subsequent tasks:
     * - GET /api/health - Health check
     * - GET /api/instances - List all Streams instances
     * - GET /api/sessions - List all session IDs
     * - GET /api/sessions/{sessionId} - Get session state
     * - GET /api/sessions/{sessionId}/stream - SSE stream
     */
    private void registerEndpoints() {
        // Placeholder endpoints - will be implemented in tasks 5.3-5.6
        log.debug("Registering API endpoints");

        // Root endpoint for basic connectivity test
        app.get("/", ctx -> ctx.result("Transcription Streaming Demo API"));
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
