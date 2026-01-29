# Transcription Streaming Demo - Claude Instructions

## Project Overview

This is a Kafka Streams demo application showing real-time transcription aggregation with Interactive Queries. It streams public domain literature through Confluent Cloud, aggregates via KTables, and serves live updates via SSE to a web UI.

## Key Documents

- `SPEC.md` - Complete technical specification (read this first)
- `IMPLEMENTATION_PLAN.md` - Phased task list with checkboxes

## Project Structure

```
transcription-streaming/
├── build.gradle.kts          # Root Gradle build (multi-module)
├── settings.gradle.kts       # Module definitions
├── gradle.properties         # Confluent Cloud credentials (gitignored)
├── producer/                 # Produces simulated transcription events
│   └── src/main/java/
├── streams-app/              # Kafka Streams + REST/SSE server
│   └── src/main/java/
├── web-ui/                   # Static HTML/CSS/JS served by Javalin
│   └── src/main/resources/static/
├── scripts/                  # Demo and deployment scripts
├── k8s/                      # Kubernetes manifests
└── docker-compose.yml        # Docker deployment
```

## Technology Stack

- **Java 17** - Language
- **Gradle (Kotlin DSL)** - Build system
- **Kafka Streams** - Stream processing with KTables
- **Confluent Schema Registry** - JSON Schema serialization
- **Javalin** - Lightweight REST/SSE server
- **Confluent Cloud** - Managed Kafka backend

## Coding Conventions

### Java
- Use Java records for immutable data classes (TranscriptionSegment, TranscriptionState)
- Use `var` for local variables when type is obvious
- Prefer constructor injection over field injection
- Use SLF4J for logging

### Gradle
- Use Kotlin DSL (`.kts` files)
- Define versions in `gradle.properties` or version catalog
- Use `implementation` not `compile`

### Naming
- **Prefix convention**: All Confluent Cloud resources use `transcription-` prefix
- Session IDs: `{text-name}-{3-digit-sequence}` (e.g., `hamlet-001`)
- Package: `com.confluent.demo.transcription`
- State store: `transcription-store`
- Topic: `transcription-segments`
- Consumer group / Streams app ID: `transcription-streams`

## Key APIs

### Kafka Streams Interactive Queries
```java
// Get metadata for routing
StreamsMetadata metadata = streams.metadataForKey(
    "transcription-store", sessionId, Serdes.String().serializer());

// Query local store
ReadOnlyKeyValueStore<String, TranscriptionState> store = streams.store(
    StoreQueryParameters.fromNameAndType("transcription-store",
        QueryableStoreTypes.keyValueStore()));
```

### Javalin SSE
```java
app.sse("/api/sessions/{sessionId}/stream", client -> {
    String sessionId = client.ctx.pathParam("sessionId");
    client.sendEvent("segment", jsonData);
    client.onClose(() -> cleanup());
    client.keepAlive();
});
```

### JSON Schema Serialization
```java
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaJsonSchemaSerializer.class);
props.put(KafkaJsonSchemaSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, url);
props.put(KafkaJsonSchemaSerializerConfig.AUTO_REGISTER_SCHEMAS, true);
```

## Configuration

Secrets are injected via environment variables when Ralph starts. The environment variables are already available - **do not use `op run`** for individual commands.

**Run commands directly:**
```bash
./gradlew :streams-app:run
./gradlew :producer:run --args="--sessions 1"
```

The required environment variables are already set in the shell. Do not wrap commands with `op run` or any other secret injection.

The application reads these environment variables:
- `BOOTSTRAP_SERVERS`
- `CLUSTER_API_KEY` / `CLUSTER_API_SECRET`
- `SCHEMA_REGISTRY_URL`
- `SCHEMA_REGISTRY_API_KEY` / `SCHEMA_REGISTRY_API_SECRET`

## Running Locally

```bash
# Instance 1
./gradlew :streams-app:run --args="--port 8081 --state-dir /tmp/kafka-streams-1"

# Instance 2 (separate terminal)
./gradlew :streams-app:run --args="--port 8082 --state-dir /tmp/kafka-streams-2"

# Producer (separate terminal)
./gradlew :producer:run --args="--sessions 6"

# Open http://localhost:8081 for Web UI
```

## Testing

```bash
# Run all tests
./gradlew test

# Run specific module tests
./gradlew :streams-app:test
./gradlew :producer:test
```

## Common Issues

1. **State store not ready** - Streams app returns 503 during startup, wait for RUNNING state
2. **Session not found** - Check if partition is owned by this instance, may need redirect
3. **Schema registry auth** - Ensure both URL and credentials are set correctly

## Ralph Loop Instructions

When working autonomously:

1. **Always read SPEC.md and IMPLEMENTATION_PLAN.md first**
2. **Pick the highest-priority unchecked task**
3. **Complete the task and write a test if applicable**
4. **Mark the task complete with `[x]`**
5. **Commit with descriptive message**

If a task is unclear or blocked, add a note to the implementation plan and move to the next task.

## Documentation Updates

When making changes that affect setup or usage, update `README.md` to reflect:
- New environment variables or 1Password fields
- New Terraform resources or role bindings
- New API endpoints
- New scripts or commands
- Troubleshooting tips for errors encountered

## Do Not

- Hardcode any Confluent Cloud credentials in code (use environment variables)
- Commit `.env` files (only `.env.template` with 1Password references is safe)
- Create new files unless specified in the plan
- Skip writing tests for non-trivial logic
- Over-engineer beyond what the spec requires
