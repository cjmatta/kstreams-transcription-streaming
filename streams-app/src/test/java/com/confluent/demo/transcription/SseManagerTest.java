package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionState;
import io.javalin.http.sse.SseClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Unit tests for SseManager.
 */
@ExtendWith(MockitoExtension.class)
class SseManagerTest {

    @Mock
    private SseClient client1;

    @Mock
    private SseClient client2;

    @Mock
    private SseClient client3;

    private SseManager sseManager;

    @BeforeEach
    void setUp() {
        sseManager = new SseManager();
    }

    @Test
    void addConnection_tracksClient() {
        sseManager.addConnection("hamlet-001", client1);

        assertEquals(1, sseManager.getClientCount("hamlet-001"));
        assertEquals(1, sseManager.getTotalClientCount());
        assertEquals(1, sseManager.getActiveSessionCount());
    }

    @Test
    void addConnection_tracksMultipleClientsForSameSession() {
        sseManager.addConnection("hamlet-001", client1);
        sseManager.addConnection("hamlet-001", client2);

        assertEquals(2, sseManager.getClientCount("hamlet-001"));
        assertEquals(2, sseManager.getTotalClientCount());
        assertEquals(1, sseManager.getActiveSessionCount());
    }

    @Test
    void addConnection_tracksClientsAcrossMultipleSessions() {
        sseManager.addConnection("hamlet-001", client1);
        sseManager.addConnection("alice-002", client2);
        sseManager.addConnection("gatsby-003", client3);

        assertEquals(1, sseManager.getClientCount("hamlet-001"));
        assertEquals(1, sseManager.getClientCount("alice-002"));
        assertEquals(1, sseManager.getClientCount("gatsby-003"));
        assertEquals(3, sseManager.getTotalClientCount());
        assertEquals(3, sseManager.getActiveSessionCount());
    }

    @Test
    void removeConnection_removesClient() {
        sseManager.addConnection("hamlet-001", client1);
        sseManager.addConnection("hamlet-001", client2);

        sseManager.removeConnection("hamlet-001", client1);

        assertEquals(1, sseManager.getClientCount("hamlet-001"));
        assertEquals(1, sseManager.getTotalClientCount());
    }

    @Test
    void removeConnection_cleansUpEmptySession() {
        sseManager.addConnection("hamlet-001", client1);
        sseManager.removeConnection("hamlet-001", client1);

        assertEquals(0, sseManager.getClientCount("hamlet-001"));
        assertEquals(0, sseManager.getTotalClientCount());
        assertEquals(0, sseManager.getActiveSessionCount());
    }

    @Test
    void removeConnection_handlesNonexistentSession() {
        // Should not throw
        sseManager.removeConnection("nonexistent-999", client1);
        assertEquals(0, sseManager.getTotalClientCount());
    }

    @Test
    void broadcast_sendsEventToAllClients() {
        sseManager.addConnection("hamlet-001", client1);
        sseManager.addConnection("hamlet-001", client2);

        TranscriptionState state = new TranscriptionState(
                "hamlet-001", "hamlet", "To be, or not to be,", 1, 0, System.currentTimeMillis()
        );

        sseManager.broadcast("hamlet-001", state);

        verify(client1).sendEvent(eq("update"), anyString());
        verify(client2).sendEvent(eq("update"), anyString());
    }

    @Test
    void broadcast_onlySendsToSessionClients() {
        sseManager.addConnection("hamlet-001", client1);
        sseManager.addConnection("alice-002", client2);

        TranscriptionState state = new TranscriptionState(
                "hamlet-001", "hamlet", "To be, or not to be,", 1, 0, System.currentTimeMillis()
        );

        sseManager.broadcast("hamlet-001", state);

        verify(client1).sendEvent(eq("update"), anyString());
        verify(client2, never()).sendEvent(anyString(), anyString());
    }

    @Test
    void broadcast_handlesNoClients() {
        TranscriptionState state = new TranscriptionState(
                "hamlet-001", "hamlet", "To be, or not to be,", 1, 0, System.currentTimeMillis()
        );

        // Should not throw
        sseManager.broadcast("hamlet-001", state);
    }

    @Test
    void broadcast_handlesClientSendFailure() {
        sseManager.addConnection("hamlet-001", client1);
        sseManager.addConnection("hamlet-001", client2);

        doThrow(new RuntimeException("Connection closed")).when(client1).sendEvent(anyString(), anyString());

        TranscriptionState state = new TranscriptionState(
                "hamlet-001", "hamlet", "To be, or not to be,", 1, 0, System.currentTimeMillis()
        );

        // Should not throw, and should still send to client2
        sseManager.broadcast("hamlet-001", state);

        verify(client1).sendEvent(eq("update"), anyString());
        verify(client2).sendEvent(eq("update"), anyString());
    }

    @Test
    void getActiveSessionIds_returnsAllSessionsWithClients() {
        sseManager.addConnection("hamlet-001", client1);
        sseManager.addConnection("alice-002", client2);

        Set<String> sessionIds = sseManager.getActiveSessionIds();

        assertEquals(2, sessionIds.size());
        assertTrue(sessionIds.contains("hamlet-001"));
        assertTrue(sessionIds.contains("alice-002"));
    }

    @Test
    void getActiveSessionIds_returnsEmptySetWhenNoClients() {
        Set<String> sessionIds = sseManager.getActiveSessionIds();

        assertTrue(sessionIds.isEmpty());
    }

    @Test
    void getActiveSessionIds_returnsImmutableCopy() {
        sseManager.addConnection("hamlet-001", client1);

        Set<String> sessionIds = sseManager.getActiveSessionIds();

        assertThrows(UnsupportedOperationException.class, () -> sessionIds.add("new-session"));
    }

    @Test
    void closeAll_clearsAllConnections() {
        sseManager.addConnection("hamlet-001", client1);
        sseManager.addConnection("hamlet-001", client2);
        sseManager.addConnection("alice-002", client3);

        sseManager.closeAll();

        assertEquals(0, sseManager.getTotalClientCount());
        assertEquals(0, sseManager.getActiveSessionCount());
    }

    @Test
    void getClientCount_returnsZeroForUnknownSession() {
        assertEquals(0, sseManager.getClientCount("unknown-session"));
    }
}
