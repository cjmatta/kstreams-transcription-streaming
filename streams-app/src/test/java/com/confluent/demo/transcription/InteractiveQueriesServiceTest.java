package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionState;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyQueryMetadata;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsMetadata;
import org.apache.kafka.streams.state.HostInfo;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.apache.kafka.common.TopicPartition;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.mockito.Mockito.doAnswer;

/**
 * Unit tests for InteractiveQueriesService.
 */
@ExtendWith(MockitoExtension.class)
class InteractiveQueriesServiceTest {

    @Mock
    private KafkaStreams streams;

    @Mock
    private ReadOnlyKeyValueStore<String, TranscriptionState> store;

    @Mock
    private KeyValueIterator<String, TranscriptionState> iterator;

    private HostInfo localHostInfo;
    private InteractiveQueriesService service;

    @BeforeEach
    void setUp() {
        localHostInfo = new HostInfo("localhost", 8081);
        service = new InteractiveQueriesService(streams, localHostInfo);
    }

    @Test
    void getTranscription_returnsState_whenSessionExists() {
        String sessionId = "hamlet-001";
        TranscriptionState expectedState = new TranscriptionState(
                sessionId, "hamlet", "To be, or not to be,", 1, 0, System.currentTimeMillis()
        );

        when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);
        when(streams.store(any())).thenReturn(store);
        when(store.get(sessionId)).thenReturn(expectedState);

        Optional<TranscriptionState> result = service.getTranscription(sessionId);

        assertTrue(result.isPresent());
        assertEquals(expectedState, result.get());
    }

    @Test
    void getTranscription_returnsEmpty_whenSessionDoesNotExist() {
        String sessionId = "nonexistent-999";

        when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);
        when(streams.store(any())).thenReturn(store);
        when(store.get(sessionId)).thenReturn(null);

        Optional<TranscriptionState> result = service.getTranscription(sessionId);

        assertTrue(result.isEmpty());
    }

    @Test
    void getTranscription_returnsEmpty_whenStoreNotReady() {
        when(streams.state()).thenReturn(KafkaStreams.State.CREATED);

        Optional<TranscriptionState> result = service.getTranscription("hamlet-001");

        assertTrue(result.isEmpty());
        verify(streams, never()).store(any());
    }

    @Test
    void getAllSessionIds_returnsList_whenSessionsExist() {
        when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);
        when(streams.store(any())).thenReturn(store);
        when(store.all()).thenReturn(iterator);

        // Mock forEachRemaining to call the consumer with test data
        doAnswer(invocation -> {
            java.util.function.Consumer<KeyValue<String, TranscriptionState>> action = invocation.getArgument(0);
            action.accept(new KeyValue<>("hamlet-001", mock(TranscriptionState.class)));
            action.accept(new KeyValue<>("alice-002", mock(TranscriptionState.class)));
            return null;
        }).when(iterator).forEachRemaining(any());

        List<String> result = service.getAllSessionIds();

        assertEquals(2, result.size());
        assertTrue(result.contains("hamlet-001"));
        assertTrue(result.contains("alice-002"));
    }

    @Test
    void getAllSessionIds_returnsEmptyList_whenNoSessions() {
        when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);
        when(streams.store(any())).thenReturn(store);
        when(store.all()).thenReturn(iterator);

        // Empty iterator - forEachRemaining does nothing
        doAnswer(invocation -> null).when(iterator).forEachRemaining(any());

        List<String> result = service.getAllSessionIds();

        assertTrue(result.isEmpty());
    }

    @Test
    void getAllSessionIds_returnsEmptyList_whenStoreNotReady() {
        when(streams.state()).thenReturn(KafkaStreams.State.CREATED);

        List<String> result = service.getAllSessionIds();

        assertTrue(result.isEmpty());
        verify(streams, never()).store(any());
    }

    @Test
    void getInstanceForKey_returnsCorrectHost() {
        String sessionId = "hamlet-001";
        HostInfo remoteHost = new HostInfo("localhost", 8082);
        KeyQueryMetadata metadata = new KeyQueryMetadata(remoteHost, Set.of(), 0);

        when(streams.queryMetadataForKey(eq(StreamsConfigBuilder.STATE_STORE_NAME), eq(sessionId), any(Serializer.class)))
                .thenReturn(metadata);

        HostInfo result = service.getInstanceForKey(sessionId);

        assertEquals(remoteHost, result);
    }

    @Test
    void getInstanceForKey_returnsLocalHost_whenMetadataNotAvailable() {
        String sessionId = "hamlet-001";

        when(streams.queryMetadataForKey(eq(StreamsConfigBuilder.STATE_STORE_NAME), eq(sessionId), any(Serializer.class)))
                .thenReturn(KeyQueryMetadata.NOT_AVAILABLE);

        HostInfo result = service.getInstanceForKey(sessionId);

        assertEquals(localHostInfo, result);
    }

    @Test
    void getAllInstances_returnsAllHosts() {
        HostInfo host1 = new HostInfo("localhost", 8081);
        HostInfo host2 = new HostInfo("localhost", 8082);

        StreamsMetadata metadata1 = mock(StreamsMetadata.class);
        StreamsMetadata metadata2 = mock(StreamsMetadata.class);
        when(metadata1.hostInfo()).thenReturn(host1);
        when(metadata2.hostInfo()).thenReturn(host2);

        when(streams.streamsMetadataForStore(StreamsConfigBuilder.STATE_STORE_NAME))
                .thenReturn(List.of(metadata1, metadata2));

        List<HostInfo> result = service.getAllInstances();

        assertEquals(2, result.size());
        assertTrue(result.contains(host1));
        assertTrue(result.contains(host2));
    }

    @Test
    void isLocal_returnsTrue_whenSessionIsLocal() {
        String sessionId = "hamlet-001";
        KeyQueryMetadata metadata = new KeyQueryMetadata(localHostInfo, Set.of(), 0);

        when(streams.queryMetadataForKey(eq(StreamsConfigBuilder.STATE_STORE_NAME), eq(sessionId), any(Serializer.class)))
                .thenReturn(metadata);

        assertTrue(service.isLocal(sessionId));
    }

    @Test
    void isLocal_returnsFalse_whenSessionIsRemote() {
        String sessionId = "hamlet-001";
        HostInfo remoteHost = new HostInfo("localhost", 8082);
        KeyQueryMetadata metadata = new KeyQueryMetadata(remoteHost, Set.of(), 0);

        when(streams.queryMetadataForKey(eq(StreamsConfigBuilder.STATE_STORE_NAME), eq(sessionId), any(Serializer.class)))
                .thenReturn(metadata);

        assertFalse(service.isLocal(sessionId));
    }

    @Test
    void isReady_returnsTrue_whenRunning() {
        when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);

        assertTrue(service.isReady());
    }

    @Test
    void isReady_returnsTrue_whenRebalancing() {
        when(streams.state()).thenReturn(KafkaStreams.State.REBALANCING);

        assertTrue(service.isReady());
    }

    @Test
    void isReady_returnsFalse_whenNotRunning() {
        when(streams.state()).thenReturn(KafkaStreams.State.CREATED);

        assertFalse(service.isReady());
    }

    @Test
    void getHostInfo_returnsConfiguredHostInfo() {
        assertEquals(localHostInfo, service.getHostInfo());
    }

    @Test
    void getAllInstancesWithPartitions_returnsInstancesWithPartitions() {
        HostInfo host1 = new HostInfo("localhost", 8081);
        HostInfo host2 = new HostInfo("localhost", 8082);

        Set<TopicPartition> partitions1 = Set.of(
                new TopicPartition(StreamsConfigBuilder.TOPIC_NAME, 0),
                new TopicPartition(StreamsConfigBuilder.TOPIC_NAME, 1)
        );
        Set<TopicPartition> partitions2 = Set.of(
                new TopicPartition(StreamsConfigBuilder.TOPIC_NAME, 2),
                new TopicPartition(StreamsConfigBuilder.TOPIC_NAME, 3)
        );

        StreamsMetadata metadata1 = mock(StreamsMetadata.class);
        StreamsMetadata metadata2 = mock(StreamsMetadata.class);
        when(metadata1.hostInfo()).thenReturn(host1);
        when(metadata1.topicPartitions()).thenReturn(partitions1);
        when(metadata2.hostInfo()).thenReturn(host2);
        when(metadata2.topicPartitions()).thenReturn(partitions2);

        when(streams.streamsMetadataForStore(StreamsConfigBuilder.STATE_STORE_NAME))
                .thenReturn(List.of(metadata1, metadata2));

        List<InteractiveQueriesService.InstanceInfo> result = service.getAllInstancesWithPartitions();

        assertEquals(2, result.size());

        var info1 = result.stream().filter(i -> i.port() == 8081).findFirst().orElseThrow();
        assertEquals("localhost", info1.host());
        assertEquals(8081, info1.port());
        assertEquals("localhost:8081", info1.hostPort());
        assertEquals(Set.of(0, 1), info1.partitions());

        var info2 = result.stream().filter(i -> i.port() == 8082).findFirst().orElseThrow();
        assertEquals("localhost", info2.host());
        assertEquals(8082, info2.port());
        assertEquals("localhost:8082", info2.hostPort());
        assertEquals(Set.of(2, 3), info2.partitions());
    }

    @Test
    void getAllInstancesWithPartitions_filtersNonTopicPartitions() {
        HostInfo host = new HostInfo("localhost", 8081);

        // Include a partition from a different topic (internal changelog)
        Set<TopicPartition> partitions = Set.of(
                new TopicPartition(StreamsConfigBuilder.TOPIC_NAME, 0),
                new TopicPartition("transcription-streams-transcription-store-changelog", 0)
        );

        StreamsMetadata metadata = mock(StreamsMetadata.class);
        when(metadata.hostInfo()).thenReturn(host);
        when(metadata.topicPartitions()).thenReturn(partitions);

        when(streams.streamsMetadataForStore(StreamsConfigBuilder.STATE_STORE_NAME))
                .thenReturn(List.of(metadata));

        List<InteractiveQueriesService.InstanceInfo> result = service.getAllInstancesWithPartitions();

        assertEquals(1, result.size());
        // Only the transcription-segments partition should be included
        assertEquals(Set.of(0), result.get(0).partitions());
    }

    @Test
    void instanceInfo_hostPortReturnsCorrectFormat() {
        var info = new InteractiveQueriesService.InstanceInfo("192.168.1.100", 9092, Set.of(0, 1, 2));
        assertEquals("192.168.1.100:9092", info.hostPort());
    }
}
