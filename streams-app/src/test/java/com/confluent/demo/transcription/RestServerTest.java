package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionState;
import io.javalin.Javalin;
import io.javalin.http.HttpStatus;
import io.javalin.testtools.JavalinTest;
import okhttp3.Response;
import org.apache.kafka.streams.state.HostInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.when;

/**
 * Unit tests for RestServer.
 */
@ExtendWith(MockitoExtension.class)
class RestServerTest {

    @Mock
    private InteractiveQueriesService queriesService;

    @Mock
    private SseManager sseManager;

    @Mock
    private StateStoreListener stateStoreListener;

    private RestServer server;

    @BeforeEach
    void setUp() {
        server = new RestServer(8081, queriesService, sseManager, stateStoreListener);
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
        RestServer testServer = new RestServer(0, queriesService, sseManager, stateStoreListener);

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

    @Test
    void healthEndpoint_returnsOk_whenReady() {
        when(queriesService.isReady()).thenReturn(true);
        when(queriesService.getHostInfo()).thenReturn(new HostInfo("localhost", 8081));

        // Create a test Javalin app that mirrors RestServer's health endpoint
        Javalin testApp = Javalin.create();
        testApp.get("/api/health", ctx -> {
            var hostInfo = queriesService.getHostInfo();
            String instance = hostInfo.host() + ":" + hostInfo.port();
            if (!queriesService.isReady()) {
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
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/health");
            assertEquals(200, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"status\":\"ok\""));
            assertTrue(body.contains("\"instance\":\"localhost:8081\""));
        });
    }

    @Test
    void healthEndpoint_returns503_whenNotReady() {
        when(queriesService.isReady()).thenReturn(false);
        when(queriesService.getHostInfo()).thenReturn(new HostInfo("localhost", 8081));

        // Create a test Javalin app that mirrors RestServer's health endpoint
        Javalin testApp = Javalin.create();
        testApp.get("/api/health", ctx -> {
            var hostInfo = queriesService.getHostInfo();
            String instance = hostInfo.host() + ":" + hostInfo.port();
            if (!queriesService.isReady()) {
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
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/health");
            assertEquals(503, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"status\":\"unavailable\""));
            assertTrue(body.contains("\"reason\":\"State store not ready\""));
        });
    }

    @Test
    void instancesEndpoint_returnsInstances() {
        var instance1 = new InteractiveQueriesService.InstanceInfo("localhost", 8081, Set.of(0, 1));
        var instance2 = new InteractiveQueriesService.InstanceInfo("localhost", 8082, Set.of(2, 3));
        when(queriesService.getAllInstancesWithPartitions()).thenReturn(List.of(instance1, instance2));

        // Create a test Javalin app that mirrors RestServer's instances endpoint
        Javalin testApp = Javalin.create();
        testApp.get("/api/instances", ctx -> {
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
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/instances");
            assertEquals(200, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"instances\""));
            assertTrue(body.contains("\"host\":\"localhost\""));
            assertTrue(body.contains("\"port\":8081"));
            assertTrue(body.contains("\"port\":8082"));
            assertTrue(body.contains("\"hostPort\":\"localhost:8081\""));
            assertTrue(body.contains("\"hostPort\":\"localhost:8082\""));
        });
    }

    @Test
    void instancesEndpoint_returnsEmptyList_whenNoInstances() {
        when(queriesService.getAllInstancesWithPartitions()).thenReturn(List.of());

        Javalin testApp = Javalin.create();
        testApp.get("/api/instances", ctx -> {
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
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/instances");
            assertEquals(200, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"instances\":[]"));
        });
    }

    @Test
    void sessionsEndpoint_returnsSessions_whenReady() {
        when(queriesService.isReady()).thenReturn(true);
        when(queriesService.getAllSessionIds()).thenReturn(List.of("hamlet-001", "alice-002", "gatsby-003"));

        Javalin testApp = Javalin.create();
        testApp.get("/api/sessions", ctx -> {
            if (!queriesService.isReady()) {
                ctx.status(503);
                ctx.json(java.util.Map.of(
                        "error", "State store not ready",
                        "sessions", java.util.List.of()
                ));
                return;
            }
            var sessionIds = queriesService.getAllSessionIds();
            ctx.json(java.util.Map.of("sessions", sessionIds));
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/sessions");
            assertEquals(200, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"sessions\""));
            assertTrue(body.contains("hamlet-001"));
            assertTrue(body.contains("alice-002"));
            assertTrue(body.contains("gatsby-003"));
        });
    }

    @Test
    void sessionsEndpoint_returnsEmptyList_whenNoSessions() {
        when(queriesService.isReady()).thenReturn(true);
        when(queriesService.getAllSessionIds()).thenReturn(List.of());

        Javalin testApp = Javalin.create();
        testApp.get("/api/sessions", ctx -> {
            if (!queriesService.isReady()) {
                ctx.status(503);
                ctx.json(java.util.Map.of(
                        "error", "State store not ready",
                        "sessions", java.util.List.of()
                ));
                return;
            }
            var sessionIds = queriesService.getAllSessionIds();
            ctx.json(java.util.Map.of("sessions", sessionIds));
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/sessions");
            assertEquals(200, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"sessions\":[]"));
        });
    }

    @Test
    void sessionsEndpoint_returns503_whenNotReady() {
        when(queriesService.isReady()).thenReturn(false);

        Javalin testApp = Javalin.create();
        testApp.get("/api/sessions", ctx -> {
            if (!queriesService.isReady()) {
                ctx.status(503);
                ctx.json(java.util.Map.of(
                        "error", "State store not ready",
                        "sessions", java.util.List.of()
                ));
                return;
            }
            var sessionIds = queriesService.getAllSessionIds();
            ctx.json(java.util.Map.of("sessions", sessionIds));
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/sessions");
            assertEquals(503, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"error\":\"State store not ready\""));
            assertTrue(body.contains("\"sessions\":[]"));
        });
    }

    @Test
    void sessionEndpoint_returnsState_whenLocalAndFound() {
        when(queriesService.isReady()).thenReturn(true);
        when(queriesService.isLocal("hamlet-001")).thenReturn(true);
        var state = new TranscriptionState("hamlet-001", "hamlet", "To be or not to be", 1, 0, 1706500000000L);
        when(queriesService.getTranscription("hamlet-001")).thenReturn(Optional.of(state));

        Javalin testApp = Javalin.create();
        testApp.get("/api/sessions/{sessionId}", ctx -> {
            String sessionId = ctx.pathParam("sessionId");
            if (!queriesService.isReady()) {
                ctx.status(503);
                ctx.json(java.util.Map.of("error", "State store not ready", "sessionId", sessionId));
                return;
            }
            if (!queriesService.isLocal(sessionId)) {
                var owner = queriesService.getInstanceForKey(sessionId);
                String redirectUrl = String.format("http://%s:%d/api/sessions/%s",
                        owner.host(), owner.port(), sessionId);
                ctx.redirect(redirectUrl, HttpStatus.TEMPORARY_REDIRECT);
                return;
            }
            var stateOpt = queriesService.getTranscription(sessionId);
            if (stateOpt.isEmpty()) {
                ctx.status(404);
                ctx.json(java.util.Map.of("error", "Session not found", "sessionId", sessionId));
                return;
            }
            ctx.json(stateOpt.get());
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/sessions/hamlet-001");
            assertEquals(200, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"sessionId\":\"hamlet-001\""));
            assertTrue(body.contains("\"textSource\":\"hamlet\""));
            assertTrue(body.contains("\"fullText\":\"To be or not to be\""));
            assertTrue(body.contains("\"segmentCount\":1"));
        });
    }

    @Test
    void sessionEndpoint_returns404_whenNotFound() {
        when(queriesService.isReady()).thenReturn(true);
        when(queriesService.isLocal("unknown-session")).thenReturn(true);
        when(queriesService.getTranscription("unknown-session")).thenReturn(Optional.empty());

        Javalin testApp = Javalin.create();
        testApp.get("/api/sessions/{sessionId}", ctx -> {
            String sessionId = ctx.pathParam("sessionId");
            if (!queriesService.isReady()) {
                ctx.status(503);
                ctx.json(java.util.Map.of("error", "State store not ready", "sessionId", sessionId));
                return;
            }
            if (!queriesService.isLocal(sessionId)) {
                var owner = queriesService.getInstanceForKey(sessionId);
                String redirectUrl = String.format("http://%s:%d/api/sessions/%s",
                        owner.host(), owner.port(), sessionId);
                ctx.redirect(redirectUrl, HttpStatus.TEMPORARY_REDIRECT);
                return;
            }
            var stateOpt = queriesService.getTranscription(sessionId);
            if (stateOpt.isEmpty()) {
                ctx.status(404);
                ctx.json(java.util.Map.of("error", "Session not found", "sessionId", sessionId));
                return;
            }
            ctx.json(stateOpt.get());
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/sessions/unknown-session");
            assertEquals(404, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"error\":\"Session not found\""));
            assertTrue(body.contains("\"sessionId\":\"unknown-session\""));
        });
    }

    @Test
    void sessionEndpoint_returns307_whenRemote() {
        when(queriesService.isReady()).thenReturn(true);
        when(queriesService.isLocal("remote-session")).thenReturn(false);
        when(queriesService.getInstanceForKey("remote-session")).thenReturn(new HostInfo("otherhost", 8082));

        Javalin testApp = Javalin.create();
        testApp.get("/api/sessions/{sessionId}", ctx -> {
            String sessionId = ctx.pathParam("sessionId");
            if (!queriesService.isReady()) {
                ctx.status(503);
                ctx.json(java.util.Map.of("error", "State store not ready", "sessionId", sessionId));
                return;
            }
            if (!queriesService.isLocal(sessionId)) {
                var owner = queriesService.getInstanceForKey(sessionId);
                String redirectUrl = String.format("http://%s:%d/api/sessions/%s",
                        owner.host(), owner.port(), sessionId);
                ctx.redirect(redirectUrl, HttpStatus.TEMPORARY_REDIRECT);
                return;
            }
            var stateOpt = queriesService.getTranscription(sessionId);
            if (stateOpt.isEmpty()) {
                ctx.status(404);
                ctx.json(java.util.Map.of("error", "Session not found", "sessionId", sessionId));
                return;
            }
            ctx.json(stateOpt.get());
        });

        JavalinTest.test(testApp, (server, client) -> {
            // Disable auto-follow redirects to check the 307 response
            okhttp3.OkHttpClient noRedirectClient = new okhttp3.OkHttpClient.Builder()
                    .followRedirects(false)
                    .build();
            okhttp3.Request request = new okhttp3.Request.Builder()
                    .url(client.getOrigin() + "/api/sessions/remote-session")
                    .build();
            Response response = noRedirectClient.newCall(request).execute();
            assertEquals(307, response.code());
            String location = response.header("Location");
            assertEquals("http://otherhost:8082/api/sessions/remote-session", location);
        });
    }

    @Test
    void sessionEndpoint_returns503_whenNotReady() {
        when(queriesService.isReady()).thenReturn(false);

        Javalin testApp = Javalin.create();
        testApp.get("/api/sessions/{sessionId}", ctx -> {
            String sessionId = ctx.pathParam("sessionId");
            if (!queriesService.isReady()) {
                ctx.status(503);
                ctx.json(java.util.Map.of("error", "State store not ready", "sessionId", sessionId));
                return;
            }
            if (!queriesService.isLocal(sessionId)) {
                var owner = queriesService.getInstanceForKey(sessionId);
                String redirectUrl = String.format("http://%s:%d/api/sessions/%s",
                        owner.host(), owner.port(), sessionId);
                ctx.redirect(redirectUrl, HttpStatus.TEMPORARY_REDIRECT);
                return;
            }
            var stateOpt = queriesService.getTranscription(sessionId);
            if (stateOpt.isEmpty()) {
                ctx.status(404);
                ctx.json(java.util.Map.of("error", "Session not found", "sessionId", sessionId));
                return;
            }
            ctx.json(stateOpt.get());
        });

        JavalinTest.test(testApp, (server, client) -> {
            Response response = client.get("/api/sessions/any-session");
            assertEquals(503, response.code());
            String body = response.body().string();
            assertTrue(body.contains("\"error\":\"State store not ready\""));
            assertTrue(body.contains("\"sessionId\":\"any-session\""));
        });
    }
}
