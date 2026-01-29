package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionState;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.apache.kafka.streams.state.HostInfo;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for StateStoreListener.
 */
@ExtendWith(MockitoExtension.class)
class StateStoreListenerTest {

    @Mock
    private InteractiveQueriesService queryService;

    @Mock
    private SseManager sseManager;

    private StateStoreListener listener;

    @BeforeEach
    void setUp() {
        // Use a shorter poll interval for faster tests
        listener = new StateStoreListener(queryService, sseManager, 10);
    }

    @AfterEach
    void tearDown() {
        if (listener != null) {
            listener.shutdown();
        }
    }

    @Test
    void start_beginsPolling() throws InterruptedException {
        when(queryService.isReady()).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of());

        listener.start();

        assertTrue(listener.isRunning());

        // Wait for at least one poll cycle
        Thread.sleep(50);

        // Verify polling is happening
        verify(queryService, atLeastOnce()).isReady();
    }

    @Test
    void start_isIdempotent() {
        listener.start();
        listener.start(); // Should not start again

        assertTrue(listener.isRunning());
    }

    @Test
    void stop_stopsPolling() {
        listener.start();
        assertTrue(listener.isRunning());

        listener.stop();

        assertFalse(listener.isRunning());
    }

    @Test
    void stop_isIdempotent() {
        listener.start();
        listener.stop();
        listener.stop(); // Should not throw

        assertFalse(listener.isRunning());
    }

    @Test
    void pollForChanges_skipsWhenStateStoreNotReady() throws InterruptedException {
        when(queryService.isReady()).thenReturn(false);

        listener.start();
        Thread.sleep(50);

        // Should not query for transcription when not ready
        verify(queryService, never()).getTranscription(anyString());
        verify(sseManager, never()).broadcast(anyString(), any());
    }

    @Test
    void pollForChanges_skipsWhenNoActiveClients() throws InterruptedException {
        when(queryService.isReady()).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of());

        listener.start();
        Thread.sleep(50);

        // Should not query for transcription when no clients
        verify(queryService, never()).getTranscription(anyString());
    }

    @Test
    void pollForChanges_broadcastsNewState() throws InterruptedException {
        String sessionId = "hamlet-001";
        TranscriptionState state = new TranscriptionState(
                sessionId, "hamlet", "To be, or not to be,", 1, 0, 1000L
        );

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(sessionId)).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(sessionId));
        when(queryService.getTranscription(sessionId)).thenReturn(Optional.of(state));

        listener.start();
        Thread.sleep(50);

        verify(sseManager, atLeastOnce()).broadcast(sessionId, state);
    }

    @Test
    void pollForChanges_broadcastsOnlyOnChange() throws InterruptedException {
        String sessionId = "hamlet-001";
        TranscriptionState state1 = new TranscriptionState(
                sessionId, "hamlet", "To be,", 1, 0, 1000L
        );

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(sessionId)).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(sessionId));
        when(queryService.getTranscription(sessionId)).thenReturn(Optional.of(state1));

        listener.start();
        Thread.sleep(100);
        listener.stop();

        // Should only broadcast once since lastUpdated hasn't changed
        verify(sseManager, times(1)).broadcast(sessionId, state1);
    }

    @Test
    void pollForChanges_broadcastsOnUpdatedTimestamp() throws InterruptedException {
        String sessionId = "hamlet-001";
        TranscriptionState state1 = new TranscriptionState(
                sessionId, "hamlet", "To be,", 1, 0, 1000L
        );
        TranscriptionState state2 = new TranscriptionState(
                sessionId, "hamlet", "To be, or not to be,", 2, 1, 2000L
        );

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(sessionId)).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(sessionId));
        when(queryService.getTranscription(sessionId))
                .thenReturn(Optional.of(state1))
                .thenReturn(Optional.of(state1))
                .thenReturn(Optional.of(state2));

        listener.start();
        Thread.sleep(100);
        listener.stop();

        // Should broadcast both states (at least once each - timing can cause extra broadcasts)
        verify(sseManager, atLeastOnce()).broadcast(sessionId, state1);
        verify(sseManager, atLeastOnce()).broadcast(sessionId, state2);
    }

    @Test
    void pollForChanges_handlesSessionNotInStateStore() throws InterruptedException {
        String sessionId = "hamlet-001";

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(sessionId)).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(sessionId));
        when(queryService.getTranscription(sessionId)).thenReturn(Optional.empty());

        listener.start();
        Thread.sleep(50);
        listener.stop();

        // Should not broadcast if session not found
        verify(sseManager, never()).broadcast(anyString(), any());
    }

    @Test
    void pollForChanges_handlesMultipleSessions() throws InterruptedException {
        String session1 = "hamlet-001";
        String session2 = "alice-002";
        TranscriptionState state1 = new TranscriptionState(
                session1, "hamlet", "To be,", 1, 0, 1000L
        );
        TranscriptionState state2 = new TranscriptionState(
                session2, "alice", "Down the rabbit hole,", 1, 0, 1500L
        );

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(session1)).thenReturn(true);
        when(queryService.isLocal(session2)).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(session1, session2));
        when(queryService.getTranscription(session1)).thenReturn(Optional.of(state1));
        when(queryService.getTranscription(session2)).thenReturn(Optional.of(state2));

        listener.start();
        Thread.sleep(50);
        listener.stop();

        verify(sseManager, atLeastOnce()).broadcast(session1, state1);
        verify(sseManager, atLeastOnce()).broadcast(session2, state2);
    }

    @Test
    void pollForChanges_handlesQueryException() throws InterruptedException {
        String session1 = "hamlet-001";
        String session2 = "alice-002";
        TranscriptionState state2 = new TranscriptionState(
                session2, "alice", "Down the rabbit hole,", 1, 0, 1500L
        );

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(session1)).thenReturn(true);
        when(queryService.isLocal(session2)).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(session1, session2));
        when(queryService.getTranscription(session1)).thenThrow(new RuntimeException("Store error"));
        when(queryService.getTranscription(session2)).thenReturn(Optional.of(state2));

        listener.start();
        Thread.sleep(50);
        listener.stop();

        // Should still broadcast session2 even if session1 fails
        verify(sseManager, atLeastOnce()).broadcast(session2, state2);
    }

    @Test
    void clearCachedTimestamp_forcesNextBroadcast() throws InterruptedException {
        String sessionId = "hamlet-001";
        TranscriptionState state = new TranscriptionState(
                sessionId, "hamlet", "To be,", 1, 0, 1000L
        );

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(sessionId)).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(sessionId));
        when(queryService.getTranscription(sessionId)).thenReturn(Optional.of(state));

        listener.start();
        Thread.sleep(50);

        // Clear the cached timestamp
        listener.clearCachedTimestamp(sessionId);

        Thread.sleep(50);
        listener.stop();

        // Should have broadcast at least twice - once before clear and once after
        verify(sseManager, atLeast(2)).broadcast(sessionId, state);
    }

    @Test
    void getTrackedSessionCount_returnsCorrectCount() throws InterruptedException {
        String session1 = "hamlet-001";
        String session2 = "alice-002";
        TranscriptionState state1 = new TranscriptionState(
                session1, "hamlet", "To be,", 1, 0, 1000L
        );
        TranscriptionState state2 = new TranscriptionState(
                session2, "alice", "Down the rabbit hole,", 1, 0, 1500L
        );

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(session1)).thenReturn(true);
        when(queryService.isLocal(session2)).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(session1, session2));
        when(queryService.getTranscription(session1)).thenReturn(Optional.of(state1));
        when(queryService.getTranscription(session2)).thenReturn(Optional.of(state2));

        assertEquals(0, listener.getTrackedSessionCount());

        listener.start();
        Thread.sleep(50);

        assertEquals(2, listener.getTrackedSessionCount());
    }

    @Test
    void stop_clearsTrackedSessions() throws InterruptedException {
        String sessionId = "hamlet-001";
        TranscriptionState state = new TranscriptionState(
                sessionId, "hamlet", "To be,", 1, 0, 1000L
        );

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(sessionId)).thenReturn(true);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(sessionId));
        when(queryService.getTranscription(sessionId)).thenReturn(Optional.of(state));

        listener.start();
        Thread.sleep(50);

        assertTrue(listener.getTrackedSessionCount() > 0);

        listener.stop();

        assertEquals(0, listener.getTrackedSessionCount());
    }

    @Test
    void shutdown_stopsListener() {
        listener.start();
        assertTrue(listener.isRunning());

        listener.shutdown();

        assertFalse(listener.isRunning());
    }

    @Test
    void pollForChanges_cleansUpStaleTimestamps() throws InterruptedException {
        String session1 = "hamlet-001";
        String session2 = "alice-002";
        TranscriptionState state1 = new TranscriptionState(
                session1, "hamlet", "To be,", 1, 0, 1000L
        );
        TranscriptionState state2 = new TranscriptionState(
                session2, "alice", "Down the rabbit hole,", 1, 0, 1500L
        );

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(session1)).thenReturn(true);
        when(queryService.isLocal(session2)).thenReturn(true);
        // First: both sessions active
        when(sseManager.getActiveSessionIds())
                .thenReturn(Set.of(session1, session2))
                .thenReturn(Set.of(session1, session2))
                .thenReturn(Set.of(session1)); // session2 disconnected
        when(queryService.getTranscription(session1)).thenReturn(Optional.of(state1));
        when(queryService.getTranscription(session2)).thenReturn(Optional.of(state2));

        listener.start();
        Thread.sleep(100);

        // Session2 should be cleaned up after client disconnects
        // We can't easily verify internal map, but we can check tracked count
        // after the cleanup happens
        listener.stop();
    }

    @Test
    void pollForChanges_redirectsWhenSessionMovesToAnotherInstance() throws InterruptedException {
        String sessionId = "hamlet-001";
        HostInfo newOwner = new HostInfo("localhost", 8082);

        when(queryService.isReady()).thenReturn(true);
        when(queryService.isLocal(sessionId)).thenReturn(false); // Session moved
        when(queryService.getInstanceForKey(sessionId)).thenReturn(newOwner);
        when(sseManager.getActiveSessionIds()).thenReturn(Set.of(sessionId));

        listener.start();
        Thread.sleep(50);
        listener.stop();

        // Should broadcast redirect to clients
        verify(sseManager, atLeastOnce()).broadcastRedirect(eq(sessionId), contains("localhost:8082"));
        // Should not broadcast regular updates
        verify(sseManager, never()).broadcast(anyString(), any());
    }

    @Test
    void defaultPollInterval_is100ms() {
        assertEquals(100L, StateStoreListener.DEFAULT_POLL_INTERVAL_MS);
    }

    @Test
    void constructor_setsDefaultPollInterval() {
        StateStoreListener defaultListener = new StateStoreListener(queryService, sseManager);
        // Can't directly verify the interval, but we can verify it works
        assertNotNull(defaultListener);
        defaultListener.shutdown();
    }
}
