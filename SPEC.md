# Transcription Streaming Demo - Specification

## Overview

A demonstration application showcasing Kafka Streams with KTables and Interactive Queries for real-time transcription aggregation and streaming. The demo streams public domain literature through Kafka, aggregates it using Kafka Streams, and serves live updates to a web UI via Server-Sent Events (SSE).

## Goals

1. **Demonstrate Interactive Queries** - Queries route to correct instance automatically
2. **Show durability/scalability** - Instances can be added/removed without service interruption
3. **Engage customers visually** - Web UI shows live streaming transcripts
4. **Deployable anywhere** - Run locally, via Docker, or on Kubernetes

## Architecture

```
┌─────────────────┐       ┌─────────────────────────────────────┐
│    Producer     │       │         Confluent Cloud             │
│  (Gutenberg     │──────▶│  ┌─────────────────────────────┐   │
│   Texts)        │       │  │ transcriptions (6 partitions)│   │
└─────────────────┘       │  └─────────────────────────────┘   │
                          │  ┌─────────────────────────────┐   │
                          │  │     Schema Registry         │   │
                          │  └─────────────────────────────┘   │
                          └─────────────────────────────────────┘
                                          │
                    ┌─────────────────────┼─────────────────────┐
                    │                     │                     │
                    ▼                     ▼                     ▼
            ┌──────────────┐      ┌──────────────┐      ┌──────────────┐
            │ Streams :8081│      │ Streams :8082│      │ Streams :8083│
            │ ┌──────────┐ │      │ ┌──────────┐ │      │ ┌──────────┐ │
            │ │ KTable   │ │      │ │ KTable   │ │      │ │ KTable   │ │
            │ │ (P0, P1) │ │      │ │ (P2, P3) │ │      │ │ (P4, P5) │ │
            │ └──────────┘ │      │ └──────────┘ │      │ └──────────┘ │
            │ ┌──────────┐ │      │ ┌──────────┐ │      │ ┌──────────┐ │
            │ │ Standby  │ │      │ │ Standby  │ │      │ │ Standby  │ │
            │ │ (P2, P3) │ │      │ │ (P4, P5) │ │      │ │ (P0, P1) │ │
            │ └──────────┘ │      │ └──────────┘ │      │ └──────────┘ │
            │ ┌──────────┐ │      │ ┌──────────┐ │      │ ┌──────────┐ │
            │ │ REST/SSE │ │      │ │ REST/SSE │ │      │ │ REST/SSE │ │
            │ └──────────┘ │      │ └──────────┘ │      │ └──────────┘ │
            └──────────────┘      └──────────────┘      └──────────────┘
                    │                     │                     │
                    └─────────────────────┼─────────────────────┘
                                          │
                                          ▼
                                   ┌──────────────┐
                                   │   Web UI     │
                                   │ (HTML + SSE) │
                                   └──────────────┘
```

## Components

### 1. Producer App (`producer`)

Streams public domain texts from Project Gutenberg through Kafka.

**Responsibilities:**
- Load text files from resources
- Parse into sentences/segments
- Produce to `transcription-segments` topic with session ID as key
- Configurable delay between segments (default: 750ms)
- Support multiple concurrent sessions streaming different texts

**Texts included:**
- Hamlet (Shakespeare)
- Alice in Wonderland (Carroll)
- The Great Gatsby (Fitzgerald)
- Pride and Prejudice (Austen)
- The Odyssey (Homer)
- Frankenstein (Shelley)

**Session ID format:** `{text-name}-{3-digit-sequence}` (e.g., `hamlet-001`, `frankenstein-042`)

### 2. Streams App (`streams-app`)

Kafka Streams application that aggregates transcription segments and exposes state via Interactive Queries.

**Kafka Streams topology:**
```
transcription-segments topic
       │
       ▼
  groupByKey()
       │
       ▼
  aggregate() ──▶ KTable<String, TranscriptionState>
       │                      │
       ▼                      ▼
  materialized as        queryable via
  "transcription-store"  Interactive Queries
```

**State store configuration:**
- Store name: `transcription-store`
- Key: Session ID (String)
- Value: TranscriptionState (JSON)
- Standby replicas: 1

**REST API (via Javalin):**

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/sessions` | GET | List all active session IDs |
| `/api/sessions/{sessionId}` | GET | Get current transcript for session |
| `/api/sessions/{sessionId}/stream` | GET | SSE stream of transcript updates |
| `/api/instances` | GET | List all Streams instances and their partitions |
| `/api/health` | GET | Health check |

**Javalin route syntax:**
```java
// Path parameters use {param} syntax, accessed via ctx.pathParam("param")
app.get("/api/sessions/{sessionId}", ctx -> {
    String sessionId = ctx.pathParam("sessionId");
    // ...
});

// SSE endpoint
app.sse("/api/sessions/{sessionId}/stream", client -> {
    String sessionId = client.ctx.pathParam("sessionId");
    client.sendEvent("connected", initialState);
    client.onClose(() -> cleanup(sessionId));
    client.keepAlive(); // maintain connection for broadcasting
});
```

**SSE event format:**
```
event: update
data: {"sessionId":"hamlet-001","fullText":"To be, or not to be,","segmentCount":1,"lastUpdated":1706500000000}

event: update
data: {"sessionId":"hamlet-001","fullText":"To be, or not to be, that is the question:","segmentCount":2,"lastUpdated":1706500001000}
```

Each SSE event sends the complete current state. The client replaces its displayed text with `fullText` on each update. This is simpler than incremental updates and handles reconnection gracefully (client always gets full state).

**Interactive Query implementation:**

```java
// Configure application.server for IQ discovery (unique per instance)
props.put(StreamsConfig.APPLICATION_SERVER_CONFIG, "localhost:8081");

// Find which instance owns a specific session
StreamsMetadata metadata = streams.metadataForKey(
    "transcription-store",
    sessionId,
    Serdes.String().serializer()
);
// metadata.host() and metadata.port() tell us where to route

// Get all instances for the store
Collection<StreamsMetadata> allHosts = streams.allMetadataForStore("transcription-store");

// Query local state store
ReadOnlyKeyValueStore<String, TranscriptionState> store =
    streams.store(
        StoreQueryParameters.fromNameAndType(
            "transcription-store",
            QueryableStoreTypes.keyValueStore()
        )
    );
TranscriptionState state = store.get(sessionId);
```

**IQ routing behavior:**
- Each instance handles queries for sessions whose partitions it owns
- For sessions on other instances, **proxy the request** to the correct instance and return the result
- Client always talks to a single endpoint; routing is transparent
- `/api/instances` endpoint allows UI to discover all instances (for status display)

**Proxying implementation:**
```java
// If session is not local, proxy to the owning instance
StreamsMetadata metadata = streams.metadataForKey("transcription-store", sessionId, ...);
if (!metadata.host().equals(thisHost) || metadata.port() != thisPort) {
    // Proxy request to http://{metadata.host()}:{metadata.port()}/api/sessions/{sessionId}
    String targetUrl = String.format("http://%s:%d/api/sessions/%s",
        metadata.host(), metadata.port(), sessionId);
    // Use HTTP client to fetch and return response
}
```

### 3. Web UI (`web-ui`)

Static HTML/CSS/JS application served by Javalin.

**Features:**
- Dashboard showing multiple session panels (up to 6 visible)
- Each panel shows:
  - Session ID and text title
  - Which instance is serving (port number)
  - Connection status indicator
  - Live-scrolling transcript text
- Instance status bar showing which Streams instances are up/down
- Reset button to clear all state and restart
- Add Session button to start a new transcription stream

**Layout:**
```
┌──────────────────────────────────────────────────────────────────────┐
│  Live Transcription Streaming Demo               [Reset] [+ Session] │
│  Powered by Kafka Streams                                            │
├──────────────────────────────────────────────────────────────────────┤
│ Instances: ● :8081  ● :8082  ○ :8083                                 │
├──────────────────────────────────────────────────────────────────────┤
│ ┌────────────────────┐ ┌────────────────────┐ ┌────────────────────┐ │
│ │ hamlet-001         │ │ alice-002          │ │ frankenstein-003   │ │
│ │ via :8081 ● Live   │ │ via :8082 ● Live   │ │ via :8081 ● Live   │ │
│ ├────────────────────┤ ├────────────────────┤ ├────────────────────┤ │
│ │ [transcript text]  │ │ [transcript text]  │ │ [transcript text]  │ │
│ └────────────────────┘ └────────────────────┘ └────────────────────┘ │
└──────────────────────────────────────────────────────────────────────┘
```

## Data Models

### TranscriptionSegment (Kafka message value)

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "TranscriptionSegment",
  "type": "object",
  "properties": {
    "sessionId": { "type": "string" },
    "segmentIndex": { "type": "integer" },
    "text": { "type": "string" },
    "timestamp": { "type": "integer" },
    "textSource": { "type": "string" }
  },
  "required": ["sessionId", "segmentIndex", "text", "timestamp", "textSource"]
}
```

### TranscriptionState (KTable value)

```json
{
  "sessionId": "hamlet-001",
  "textSource": "hamlet",
  "fullText": "To be, or not to be, that is the question: ...",
  "segmentCount": 42,
  "lastSegmentIndex": 41,
  "lastUpdated": 1706500001000
}
```

**Design note:** We store concatenated `fullText` rather than an array of segments to avoid unbounded growth. For SSE streaming, we track `lastSegmentIndex` so clients can detect new content. A typical 5-minute session at 750ms intervals = ~400 segments, ~40KB of text, which is acceptable for a demo. Real transcription systems would likely use windowing or separate topics for segments vs. aggregates.

## Configuration

### Confluent Cloud Connection

All secrets are managed via **1Password**. The application reads from environment variables:

```
BOOTSTRAP_SERVERS=<cluster>.confluent.cloud:9092
CLUSTER_API_KEY=<key>
CLUSTER_API_SECRET=<secret>
SCHEMA_REGISTRY_URL=https://<sr>.confluent.cloud
SCHEMA_REGISTRY_API_KEY=<sr-key>
SCHEMA_REGISTRY_API_SECRET=<sr-secret>
```

### 1Password Integration

Create a `.env.template` with 1Password secret references:
```bash
BOOTSTRAP_SERVERS=op://Confluent/transcription-demo/bootstrap-servers
CLUSTER_API_KEY=op://Confluent/transcription-demo/cluster-api-key
CLUSTER_API_SECRET=op://Confluent/transcription-demo/cluster-api-secret
SCHEMA_REGISTRY_URL=op://Confluent/transcription-demo/schema-registry-url
SCHEMA_REGISTRY_API_KEY=op://Confluent/transcription-demo/sr-api-key
SCHEMA_REGISTRY_API_SECRET=op://Confluent/transcription-demo/sr-api-secret
```

Run applications with `op run`:
```bash
# Inject secrets and run
op run --env-file=.env.template -- ./gradlew :streams-app:run --args="--port 8081"

# Or export for shell session
eval $(op run --env-file=.env.template -- env | grep -E '^(BOOTSTRAP|CLUSTER|SCHEMA)')
```

### Terraform with 1Password

```bash
# Run Terraform with secrets injected
op run --env-file=.env.template -- terraform apply

# Terraform reads from environment variables:
# TF_VAR_kafka_api_key, TF_VAR_kafka_api_secret, etc.
```

### Resource Naming (Prefix Convention)

All Confluent Cloud resources use the `transcription-` prefix for service account ACL compatibility:

- Topic: `transcription-segments`
- Schema subjects: `transcription-segments-value`
- Consumer group / Streams app ID: `transcription-streams`

### Topic Configuration

| Topic | Partitions | Replication | Cleanup Policy | Retention |
|-------|------------|-------------|----------------|-----------|
| `transcription-segments` | 6 | 3 | delete | 1 day |

### Confluent Cloud Infrastructure (Terraform)

The `terraform/` directory contains infrastructure-as-code for:
- Topic creation with proper configuration
- Service account API keys (assumes existing SA with prefix permissions)

```hcl
# Provider configuration
provider "confluent" {
  cloud_api_key    = var.confluent_cloud_api_key
  cloud_api_secret = var.confluent_cloud_api_secret
}

# Reference existing cluster
data "confluent_kafka_cluster" "demo" {
  id = var.kafka_cluster_id
  environment {
    id = var.environment_id
  }
}

# Topic resource
resource "confluent_kafka_topic" "segments" {
  kafka_cluster {
    id = data.confluent_kafka_cluster.demo.id
  }
  topic_name       = "transcription-segments"
  partitions_count = 6
  rest_endpoint    = data.confluent_kafka_cluster.demo.rest_endpoint

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "86400000"  # 1 day
  }

  credentials {
    key    = var.kafka_api_key
    secret = var.kafka_api_secret
  }
}
```

### Streams Configuration

| Property | Value | Notes |
|----------|-------|-------|
| `StreamsConfig.APPLICATION_ID_CONFIG` | transcription-streams | Consumer group ID |
| `StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG` | 1 | Hot standby for failover |
| `StreamsConfig.STATE_DIR_CONFIG` | /tmp/kafka-streams-{n} | Unique per instance |
| `StreamsConfig.APPLICATION_SERVER_CONFIG` | localhost:{port} | Unique per instance, for IQ discovery |
| `StreamsConfig.REPLICATION_FACTOR_CONFIG` | 3 | For changelog topics |

**JSON Schema Serde configuration:**
```java
// Producer config
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaJsonSchemaSerializer.class);
props.put(KafkaJsonSchemaSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
props.put(KafkaJsonSchemaSerializerConfig.AUTO_REGISTER_SCHEMAS, true);

// Consumer/Streams config
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaJsonSchemaDeserializer.class);
props.put(KafkaJsonSchemaDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
props.put(KafkaJsonSchemaDeserializerConfig.JSON_VALUE_TYPE, TranscriptionSegment.class);
```

### Instance Configuration

Each instance runs on a different port:
- Instance 1: HTTP port 8081, state dir `/tmp/kafka-streams-1`
- Instance 2: HTTP port 8082, state dir `/tmp/kafka-streams-2`
- Instance 3: HTTP port 8083, state dir `/tmp/kafka-streams-3`

## Deployment Options

### Option 1: Local (JVM)
Run each component directly via Gradle:
```bash
./gradlew :streams-app:run --args="--port 8081"
./gradlew :producer:run --args="--sessions 6"
```

### Option 2: Docker Compose
Multi-container deployment for easy demo setup:

```yaml
# docker-compose.yml structure
services:
  streams-1:
    image: transcription-streams:latest
    ports: ["8081:8080"]
    environment:
      - INSTANCE_ID=1
      - BOOTSTRAP_SERVERS=${BOOTSTRAP_SERVERS}
  streams-2:
    image: transcription-streams:latest
    ports: ["8082:8080"]
    environment:
      - INSTANCE_ID=2
  streams-3:
    image: transcription-streams:latest
    ports: ["8083:8080"]
    environment:
      - INSTANCE_ID=3
  producer:
    image: transcription-producer:latest
    environment:
      - SESSION_COUNT=6
      - SEGMENT_DELAY_MS=750
```

**Docker requirements:**
- Dockerfile for streams-app (multi-stage build, JRE 17)
- Dockerfile for producer
- docker-compose.yml with environment variable passthrough
- `.env.example` for Confluent Cloud credentials

### Option 3: Kubernetes (Local)
Deploy to local Kubernetes (Docker Desktop, Rancher Desktop, or Kind):

**Kubernetes manifests:**
```
k8s/
├── namespace.yaml
├── secrets.yaml.example
├── streams-deployment.yaml    # 3 replicas with anti-affinity
├── streams-service.yaml       # Headless for instance discovery
├── producer-deployment.yaml   # 1 replica
└── ingress.yaml               # Optional, for external access
```

**Key Kubernetes features:**
- StatefulSet for streams-app (stable network IDs for IQ discovery)
- Headless Service for inter-instance communication
- ConfigMap for non-secret configuration
- Secret for Confluent Cloud credentials
- Horizontal Pod Autoscaler (optional, for demo)

**Instance discovery in Kubernetes:**
- Each streams pod has a stable DNS name: `streams-0.streams.transcription.svc.cluster.local`
- Interactive Queries configured with pod DNS names
- Service mesh not required for this demo

## Demo Scenarios

### Scenario 1: Basic Streaming
1. Start 3 Streams instances
2. Start producer with 6 sessions (one per partition)
3. Open Web UI
4. Watch transcripts stream in real-time
5. Note which instance serves which session

### Scenario 2: Interactive Query Routing
1. Use curl to query a session: `curl http://localhost:8081/api/sessions/hamlet-001`
2. Instance 8081 may not own that partition
3. Response includes redirect or proxied data from correct instance
4. UI shows "via :808X" proving routing works

### Scenario 3: Failover
1. Streams app running on 3 instances
2. Kill instance 8082 (Ctrl+C)
3. Sessions previously served by 8082 briefly show "Reconnecting..."
4. Standby on 8081 or 8083 takes over
5. Sessions resume streaming with no data loss
6. UI updates to show new serving instance

### Scenario 4: Scale Out
1. Start with 1 instance (owns all 6 partitions)
2. Start second instance
3. Watch partitions rebalance (3 each)
4. Start third instance
5. Watch partitions rebalance (2 each)
6. UI shows load distributed across instances

### Scenario 5: Reset
1. Click Reset button in UI
2. Clears Kafka topic (or truncates)
3. Clears local state stores
4. Restarts producer with fresh sessions

## Reset Mechanism

A reset script (`scripts/reset-demo.sh`) that:
1. Deletes and recreates the `transcription-segments` topic
2. Clears state store directories
3. Optionally restarts all components

## Non-Goals (Out of Scope)

- Production-grade error handling
- Authentication/authorization
- Multi-datacenter deployment
- Exactly-once semantics (at-least-once is fine for demo)
- Interim/corrected transcriptions
- Speaker identification
- Persistent session history beyond demo runtime

## Success Criteria

1. Producer can stream 10 concurrent sessions without backpressure
2. Web UI updates in real-time (<1s latency)
3. Killing an instance causes <5s interruption
4. UI correctly shows which instance serves each session
5. Demo can be reset and rerun cleanly
6. Works on laptop with Confluent Cloud backend
