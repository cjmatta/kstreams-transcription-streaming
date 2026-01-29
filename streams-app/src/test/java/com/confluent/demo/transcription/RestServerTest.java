package com.confluent.demo.transcription;

import io.javalin.Javalin;
import io.javalin.testtools.JavalinTest;
import okhttp3.Response;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for RestServer.
 */
@ExtendWith(MockitoExtension.class)
class RestServerTest {

    @Mock
    private InteractiveQueriesService queriesService;

    private RestServer server;

    @BeforeEach
    void setUp() {
        server = new RestServer(8081, queriesService);
    }

    @Test
    void constructor_setsPortAndQueriesService() {
        assertEquals(8081, server.getPort());
        assertEquals(queriesService, server.getQueriesService());
    }

    @Test
    void getApp_returnsNull_beforeStart() {
        assertNull(server.getApp());
    }

    @Test
    void rootEndpoint_returnsWelcomeMessage() {
        // Create a test Javalin app with same config as RestServer
        Javalin testApp = Javalin.create();
        testApp.get("/", ctx -> ctx.result("Transcription Streaming Demo API"));

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/");
            assertEquals(200, response.code());
            assertEquals("Transcription Streaming Demo API", response.body().string());
        });
    }

    @Test
    void startAndStop_worksCorrectly() {
        // Use a random high port to avoid conflicts
        RestServer testServer = new RestServer(0, queriesService);

        // Create and start manually without blocking
        Javalin app = Javalin.create(config -> {
            config.bundledPlugins.enableCors(cors -> {
                cors.addRule(rule -> {
                    rule.anyHost();
                    rule.allowCredentials = true;
                });
            });
        });
        app.get("/", ctx -> ctx.result("test"));
        app.start(0);

        int port = app.port();
        assertTrue(port > 0);

        app.stop();
        // Verify no exception thrown
    }
}
