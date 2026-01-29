package com.confluent.demo.transcription;

import com.confluent.demo.transcription.model.TranscriptionState;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyQueryMetadata;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsMetadata;
import org.apache.kafka.streams.state.HostInfo;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Service for Interactive Queries against the Kafka Streams state store.
 *
 * Provides methods to query the local state store and discover which instance
 * owns a particular session key for request routing.
 */
public class InteractiveQueriesService {

    private static final Logger log = LoggerFactory.getLogger(InteractiveQueriesService.class);

    private final KafkaStreams streams;
    private final HostInfo hostInfo;

    /**
     * Creates a new InteractiveQueriesService.
     *
     * @param streams  The KafkaStreams instance to query
     * @param hostInfo The host info for this instance (host:port)
     */
    public InteractiveQueriesService(KafkaStreams streams, HostInfo hostInfo) {
        this.streams = streams;
        this.hostInfo = hostInfo;
    }

    /**
     * Gets the transcription state for a specific session from the local state store.
     *
     * Note: This only queries the local store. If the session is owned by another
     * instance, use {@link #getInstanceForKey(String)} to find the correct instance
     * and proxy the request.
     *
     * @param sessionId The session ID to look up
     * @return Optional containing the TranscriptionState if found locally, empty otherwise
     */
    public Optional<TranscriptionState> getTranscription(String sessionId) {
        if (!isReady()) {
            log.warn("State store not ready, returning empty for session: {}", sessionId);
            return Optional.empty();
        }

        try {
            ReadOnlyKeyValueStore<String, TranscriptionState> store = getStateStore();
            TranscriptionState state = store.get(sessionId);
            return Optional.ofNullable(state);
        } catch (Exception e) {
            log.error("Error querying state store for session {}: {}", sessionId, e.getMessage(), e);
            return Optional.empty();
        }
    }

    /**
     * Gets all session IDs from the local state store.
     *
     * Note: This only returns sessions owned by this instance. To get all sessions
     * across the cluster, query all instances via {@link #getAllInstances()}.
     *
     * @return List of session IDs owned by this instance
     */
    public List<String> getAllSessionIds() {
        if (!isReady()) {
            log.warn("State store not ready, returning empty session list");
            return List.of();
        }

        try {
            ReadOnlyKeyValueStore<String, TranscriptionState> store = getStateStore();
            List<String> sessionIds = new ArrayList<>();
            store.all().forEachRemaining(kv -> sessionIds.add(kv.key));
            return sessionIds;
        } catch (Exception e) {
            log.error("Error listing sessions from state store: {}", e.getMessage(), e);
            return List.of();
        }
    }

    /**
     * Finds which Kafka Streams instance owns the partition for a given session key.
     *
     * Uses Kafka Streams metadata to determine which instance should handle queries
     * for this session. If the returned HostInfo matches this instance, the session
     * is local. Otherwise, requests should be proxied to the returned host.
     *
     * @param sessionId The session ID to locate
     * @return HostInfo of the instance owning this session's partition
     */
    public HostInfo getInstanceForKey(String sessionId) {
        KeyQueryMetadata metadata = streams.queryMetadataForKey(
                StreamsConfigBuilder.STATE_STORE_NAME,
                sessionId,
                Serdes.String().serializer()
        );

        if (metadata == null || metadata == KeyQueryMetadata.NOT_AVAILABLE) {
            log.warn("Metadata not available for session: {}", sessionId);
            return hostInfo; // Fall back to local instance
        }

        return metadata.activeHost();
    }

    /**
     * Returns all Kafka Streams instances that host the transcription state store.
     *
     * Can be used to:
     * - Display instance status in the UI
     * - Aggregate session lists from all instances
     * - Health monitoring
     *
     * @return List of HostInfo for all instances
     */
    public List<HostInfo> getAllInstances() {
        Collection<StreamsMetadata> allMetadata =
                streams.streamsMetadataForStore(StreamsConfigBuilder.STATE_STORE_NAME);

        List<HostInfo> instances = new ArrayList<>();
        for (StreamsMetadata metadata : allMetadata) {
            instances.add(metadata.hostInfo());
        }

        if (instances.isEmpty()) {
            log.warn("No instances found for store {}", StreamsConfigBuilder.STATE_STORE_NAME);
        }

        return instances;
    }

    /**
     * Record containing information about a Streams instance including partition assignments.
     *
     * @param host       The host name
     * @param port       The port number
     * @param partitions Set of partition numbers assigned to this instance
     */
    public record InstanceInfo(String host, int port, Set<Integer> partitions) {
        /**
         * Returns the host:port string.
         *
         * @return host:port format
         */
        public String hostPort() {
            return host + ":" + port;
        }
    }

    /**
     * Returns all Kafka Streams instances with their partition assignments.
     *
     * Provides detailed information about each instance including which partitions
     * it owns for the transcription state store.
     *
     * @return List of InstanceInfo for all instances
     */
    public List<InstanceInfo> getAllInstancesWithPartitions() {
        Collection<StreamsMetadata> allMetadata =
                streams.streamsMetadataForStore(StreamsConfigBuilder.STATE_STORE_NAME);

        List<InstanceInfo> instances = new ArrayList<>();
        for (StreamsMetadata metadata : allMetadata) {
            HostInfo info = metadata.hostInfo();
            Set<Integer> partitions = metadata.topicPartitions().stream()
                    .filter(tp -> tp.topic().equals(StreamsConfigBuilder.TOPIC_NAME))
                    .map(tp -> tp.partition())
                    .collect(Collectors.toSet());
            instances.add(new InstanceInfo(info.host(), info.port(), partitions));
        }

        if (instances.isEmpty()) {
            log.warn("No instances found for store {}", StreamsConfigBuilder.STATE_STORE_NAME);
        }

        return instances;
    }

    /**
     * Checks if the given session is owned by this instance.
     *
     * @param sessionId The session ID to check
     * @return true if this instance owns the partition for this session
     */
    public boolean isLocal(String sessionId) {
        HostInfo owner = getInstanceForKey(sessionId);
        return hostInfo.equals(owner);
    }

    /**
     * Returns the HostInfo for this instance.
     *
     * @return This instance's HostInfo
     */
    public HostInfo getHostInfo() {
        return hostInfo;
    }

    /**
     * Checks if the Kafka Streams application and state store are ready for queries.
     *
     * @return true if the state store is available for queries
     */
    public boolean isReady() {
        KafkaStreams.State state = streams.state();
        return state == KafkaStreams.State.RUNNING || state == KafkaStreams.State.REBALANCING;
    }

    /**
     * Gets a reference to the local state store.
     *
     * @return The ReadOnlyKeyValueStore for transcription state
     * @throws org.apache.kafka.streams.errors.InvalidStateStoreException if store is not ready
     */
    private ReadOnlyKeyValueStore<String, TranscriptionState> getStateStore() {
        return streams.store(
                StoreQueryParameters.fromNameAndType(
                        StreamsConfigBuilder.STATE_STORE_NAME,
                        QueryableStoreTypes.keyValueStore()
                )
        );
    }
}
