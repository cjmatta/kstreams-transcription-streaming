# Transcription Streaming Demo

A demonstration application showcasing **Kafka Streams with KTables and Interactive Queries** for real-time transcription aggregation and streaming. The demo streams public domain literature through Confluent Cloud, aggregates it using Kafka Streams, and serves live updates to a web UI via Server-Sent Events (SSE).

## Goals

1. **Demonstrate Interactive Queries** - Queries route to the correct Kafka Streams instance automatically
2. **Show Durability & Scalability** - Instances can be added/removed without service interruption
3. **Engage Customers Visually** - Web UI shows live streaming transcripts
4. **Deployable Anywhere** - Run locally, via Docker, or on Kubernetes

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

## Prerequisites

- **Java 17** or later
- **Gradle 8.x** (wrapper included)
- **Confluent Cloud Account** with:
  - A Kafka cluster
  - Schema Registry enabled
  - API keys for both cluster and Schema Registry
- **1Password CLI** (`op`) for secret injection
- **Confluent CLI** (`confluent`) for topic management (optional, used by reset script)

## Project Structure

```
transcription-streaming/
├── build.gradle.kts          # Root Gradle build (multi-module)
├── settings.gradle.kts       # Module definitions
├── shared/                   # Shared data models and utilities
│   └── src/main/java/
├── producer/                 # Produces simulated transcription events
│   └── src/main/java/
├── streams-app/              # Kafka Streams + REST/SSE server
│   └── src/main/java/
├── web-ui/                   # Static HTML/CSS/JS served by Javalin
│   └── src/main/resources/static/
├── scripts/                  # Demo and deployment scripts
├── terraform/                # Confluent Cloud infrastructure
├── SPEC.md                   # Technical specification
├── IMPLEMENTATION_PLAN.md    # Task list with checkboxes
└── CLAUDE.md                 # Project conventions
```

## Setup

### 1. Configure 1Password

Create a 1Password item named `transcription-demo` in your `Employee` vault with these fields:

| Field Name | Description | Example |
|------------|-------------|---------|
| `bootstrap-servers` | Kafka bootstrap servers | `pkc-xxx.us-east-2.aws.confluent.cloud:9092` |
| `cluster-api-key` | Kafka cluster API key | `ABCD1234` |
| `cluster-api-secret` | Kafka cluster API secret | `xxxxxxxx` |
| `schema-registry-url` | Schema Registry URL | `https://psrc-xxx.us-east-2.aws.confluent.cloud` |
| `sr-api-key` | Schema Registry API key | `EFGH5678` |
| `sr-api-secret` | Schema Registry API secret | `xxxxxxxx` |
| `environment-id` | Confluent Cloud environment ID | `env-xxxxx` |
| `cluster-id` | Kafka cluster ID | `lkc-xxxxx` |

### 2. Create Confluent Cloud Resources (Terraform)

```bash
cd terraform

# Initialize Terraform
terraform init

# Preview changes
op run --env-file=.env.template -- terraform plan

# Apply changes (creates topic)
op run --env-file=.env.template -- terraform apply
```

This creates the `transcription-segments` topic with 6 partitions.

### 3. Build the Project

```bash
./gradlew build
```

## Running the Demo

### Quick Start (Full Demo)

Run all components with a single script:

```bash
./scripts/demo-full.sh
```

This will:
1. Start 3 Kafka Streams instances (ports 8081, 8082, 8083)
2. Wait for all instances to become healthy
3. Start the producer with 6 concurrent sessions
4. Open the Web UI in your default browser

Press `Ctrl+C` to stop all components.

**Options:**
- `--no-producer` - Start streams only, no producer
- `--sessions N` - Number of sessions (default: 6)
- `--delay MS` - Delay between segments in ms (default: 750)
- `--open` - Open browser automatically

### Manual Start (Component by Component)

**Terminal 1 - Streams Instance 1:**
```bash
./scripts/start-streams.sh 1
```

**Terminal 2 - Streams Instance 2:**
```bash
./scripts/start-streams.sh 2
```

**Terminal 3 - Streams Instance 3:**
```bash
./scripts/start-streams.sh 3
```

**Terminal 4 - Producer:**
```bash
./scripts/start-producer.sh 6
```

**Open Web UI:**
Navigate to http://localhost:8081 in your browser.

### Producer Options

```bash
# 6 sessions with default 750ms delay
./scripts/start-producer.sh 6

# 3 sessions with 500ms delay
./scripts/start-producer.sh 3 500

# Specific texts only
./scripts/start-producer.sh 2 750 "hamlet,alice"
```

### Direct Gradle Commands

If you prefer not to use the scripts:

```bash
# Streams instance
op run --env-file=.env.template -- ./gradlew :streams-app:run --args="--port 8081 --state-dir /tmp/kafka-streams-1"

# Producer
op run --env-file=.env.template -- ./gradlew :producer:run --args="--sessions 6"
```

## Demo Scenarios

### Scenario 1: Basic Streaming

1. Start the full demo: `./scripts/demo-full.sh`
2. Open http://localhost:8081
3. Watch 6 transcripts stream simultaneously
4. Note the "via :808X" label showing which instance serves each session

### Scenario 2: Interactive Query Routing

1. With the demo running, use curl to query sessions:
   ```bash
   curl http://localhost:8081/api/sessions
   curl http://localhost:8081/api/sessions/hamlet-001
   ```
2. Try querying a session owned by a different instance:
   ```bash
   # This may return HTTP 307 redirect to the correct instance
   curl -v http://localhost:8081/api/sessions/alice-002
   ```
3. The UI shows "via :808X" to prove transparent routing works

### Scenario 3: Failover

1. Start the full demo with 3 instances
2. Note which sessions are served by instance :8082
3. Kill instance 2: Press `Ctrl+C` in that terminal (or `kill $(lsof -ti:8082)`)
4. Watch the affected sessions briefly show "Reconnecting..."
5. Within a few seconds, standby replicas on :8081 or :8083 take over
6. Sessions resume streaming with no data loss
7. UI updates to show the new serving instance

### Scenario 4: Scale Out

1. Start with just 1 instance: `./scripts/start-streams.sh 1`
2. Start producer: `./scripts/start-producer.sh 6`
3. All 6 sessions are served by :8081
4. Start instance 2: `./scripts/start-streams.sh 2`
5. Watch partitions rebalance (3 sessions each)
6. Start instance 3: `./scripts/start-streams.sh 3`
7. Watch partitions rebalance again (2 sessions each)

### Scenario 5: Reset

Reset the demo to a clean state:

```bash
./scripts/reset-demo.sh
```

This will:
- Delete and recreate the `transcription-segments` topic
- Clear local state store directories
- Print instructions for restarting

## API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/health` | GET | Health check with instance info |
| `/api/instances` | GET | List all Streams instances and their partitions |
| `/api/sessions` | GET | List all active session IDs (local only) |
| `/api/sessions/{id}` | GET | Get current transcript for a session |
| `/api/sessions/{id}/stream` | GET | SSE stream of transcript updates |

### Example API Usage

```bash
# Health check
curl http://localhost:8081/api/health
# {"status":"ok","instance":"localhost:8081"}

# List instances
curl http://localhost:8081/api/instances
# [{"host":"localhost","port":8081,"partitions":[0,3]},...]

# Get session data
curl http://localhost:8081/api/sessions/hamlet-001
# {"sessionId":"hamlet-001","textSource":"hamlet","fullText":"...","segmentCount":42,...}

# Stream updates (SSE)
curl -N -H "Accept: text/event-stream" http://localhost:8081/api/sessions/hamlet-001/stream
```

## Available Texts

The producer streams these public domain texts from Project Gutenberg:

- `hamlet` - Hamlet by William Shakespeare
- `alice` - Alice in Wonderland by Lewis Carroll
- `gatsby` - The Great Gatsby by F. Scott Fitzgerald
- `pride` - Pride and Prejudice by Jane Austen
- `odyssey` - The Odyssey by Homer
- `frankenstein` - Frankenstein by Mary Shelley

## Troubleshooting

### State store not ready (503 errors)

During startup, the Streams app may return 503 errors until the state store is fully initialized. Wait 10-30 seconds for the app to reach RUNNING state.

### Session not found (404)

The session may be owned by a different instance. The API returns HTTP 307 redirects for remote sessions. If using curl, add `-L` to follow redirects:
```bash
curl -L http://localhost:8081/api/sessions/alice-002
```

### GroupAuthorizationException

```
Not authorized to access group: transcription-streams
```

**Fix:** Ensure Terraform has applied the RBAC role bindings:
```bash
cd terraform && op run --env-file=.env.template -- terraform apply
```

### Schema Registry authentication errors

Ensure both URL and API key/secret are correctly configured in 1Password. Verify with:
```bash
op run --env-file=.env.template -- printenv | grep SCHEMA
```

### Producer not connecting

Check that:
1. The topic `transcription-segments` exists (run Terraform)
2. The cluster API key has produce permissions
3. Bootstrap servers are correct

### Clearing state for fresh start

```bash
# Remove local state stores
rm -rf /tmp/kafka-streams-*

# Or use the reset script
./scripts/reset-demo.sh
```

## Development

### Running Tests

```bash
# All tests
./gradlew test

# Specific module
./gradlew :streams-app:test
./gradlew :producer:test
./gradlew :shared:test
```

### Checking Implementation Progress

```bash
grep -c "\[x\]" IMPLEMENTATION_PLAN.md  # Completed tasks
grep -c "\[ \]" IMPLEMENTATION_PLAN.md  # Remaining tasks
```

## Technology Stack

- **Java 17** - Language
- **Gradle (Kotlin DSL)** - Build system
- **Kafka Streams** - Stream processing with KTables
- **Confluent Schema Registry** - JSON Schema serialization
- **Javalin** - Lightweight REST/SSE server
- **Confluent Cloud** - Managed Kafka backend
- **Terraform** - Infrastructure as code
- **1Password CLI** - Secret management

## License

This demo application is provided for educational and demonstration purposes.

The included public domain texts are from Project Gutenberg.
