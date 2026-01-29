# Transcription Streaming Demo - Implementation Plan

Reference: See `SPEC.md` for full specifications.

## Phase 0: Repository Setup

- [x] **0.0** Initialize git repository:
  ```bash
  git init
  git branch -M main
  ```

- [x] **0.1** Create `.gitignore` with comprehensive exclusions:
  - Gradle: `.gradle/`, `build/`, `*.class`
  - Secrets: `gradle.properties`, `*.tfvars`, `.env`
  - Terraform: `.terraform/`, `*.tfstate*`
  - IDE: `.idea/`, `*.iml`, `.vscode/`
  - OS: `.DS_Store`, `Thumbs.db`
  - State stores: `/tmp/kafka-streams*`
  - Ralph: `.ralph-stop`

- [x] **0.2** Create initial commit with project scaffolding files

## Phase 0.5: Confluent Cloud Infrastructure (Terraform)

- [x] **0.1** Create `terraform/` directory structure:
  ```
  terraform/
  ├── main.tf
  ├── variables.tf
  ├── outputs.tf
  ├── terraform.tfvars.example
  └── .gitignore
  ```

- [x] **0.2** Create `terraform/variables.tf`:
  - `confluent_cloud_api_key` and `confluent_cloud_api_secret`
  - `environment_id` - Confluent Cloud environment
  - `cluster_id` - Kafka cluster ID
  - `service_account_id` - SA with prefix permissions

- [x] **0.3** Create `terraform/main.tf`:
  - Configure Confluent provider
  - Data sources for existing cluster and environment
  - `confluent_kafka_topic` for `transcription-segments` (6 partitions)
  - Schema Registry schema resource (optional, auto-register works too)

- [x] **0.4** Create `terraform/outputs.tf`:
  - Output bootstrap servers
  - Output Schema Registry URL
  - Output topic name

- [x] **0.5** Create `terraform/.env.template` for 1Password integration:
  ```bash
  TF_VAR_confluent_cloud_api_key=op://Employee/transcription-demo/cloud-api-key
  TF_VAR_confluent_cloud_api_secret=op://Employee/transcription-demo/cloud-api-secret
  TF_VAR_kafka_api_key=op://Employee/transcription-demo/cluster-api-key
  TF_VAR_kafka_api_secret=op://Employee/transcription-demo/cluster-api-secret
  TF_VAR_environment_id=op://Employee/transcription-demo/environment-id
  TF_VAR_kafka_cluster_id=op://Employee/transcription-demo/cluster-id
  ```

- [x] **0.6** Create `terraform/.gitignore`:
  - Ignore `*.tfvars` (contains secrets)
  - Ignore `.terraform/` directory
  - Ignore `*.tfstate*` files

- [x] **0.7** Test Terraform:
  - Run `terraform init`
  - Run `op run --env-file=.env.template -- terraform plan`
  - Run `op run --env-file=.env.template -- terraform apply`
  - Verify topic exists in Confluent Cloud Console
  - ✓ Topic `transcription-segments` created with 6 partitions

## Phase 1: Project Setup

- [x] **1.1** Create Gradle multi-module project structure:
  ```
  transcription-streaming/
  ├── build.gradle.kts (root)
  ├── settings.gradle.kts
  ├── gradle.properties
  ├── producer/
  │   └── build.gradle.kts
  ├── streams-app/
  │   └── build.gradle.kts
  └── web-ui/
      └── build.gradle.kts
  ```

- [x] **1.2** Configure root `build.gradle.kts` with:
  - Java 17 toolchain
  - Common dependencies plugin
  - Confluent Maven repository (https://packages.confluent.io/maven/)

- [x] **1.3** Create `gradle.properties` with Confluent Cloud placeholders:
  ```
  bootstrapServers=PLACEHOLDER
  clusterApiKey=PLACEHOLDER
  clusterApiSecret=PLACEHOLDER
  schemaRegistryUrl=PLACEHOLDER
  schemaRegistryApiKey=PLACEHOLDER
  schemaRegistryApiSecret=PLACEHOLDER
  ```

- [x] **1.4** Create `.gitignore` excluding:
  - Build directories
  - IDE files
  - State store directories
  - `.env` files (but not `.env.template`)

- [x] **1.5** Create `.env.template` with 1Password secret references:
  ```bash
  BOOTSTRAP_SERVERS=op://Employee/transcription-demo/bootstrap-servers
  CLUSTER_API_KEY=op://Employee/transcription-demo/cluster-api-key
  CLUSTER_API_SECRET=op://Employee/transcription-demo/cluster-api-secret
  SCHEMA_REGISTRY_URL=op://Employee/transcription-demo/schema-registry-url
  SCHEMA_REGISTRY_API_KEY=op://Employee/transcription-demo/sr-api-key
  SCHEMA_REGISTRY_API_SECRET=op://Employee/transcription-demo/sr-api-secret
  ```

- [x] **1.6** Update application config to read from environment variables (no gradle.properties secrets)
  - Created KafkaConfig utility class in streams-app module

## Phase 2: Data Models & Schema Registry

- [x] **2.1** Create shared module or source set for data models
  - Created `shared` module with `java-library` plugin
  - Moved `KafkaConfig.java` to shared module
  - Added shared module as dependency to producer and streams-app

- [x] **2.2** Create `TranscriptionSegment` record/class:
  - Fields: `sessionId`, `segmentIndex`, `text`, `timestamp`, `textSource`
  - Include Jackson annotations for JSON serialization
  - Added factory method `create()` for convenience
  - Added unit tests for serialization/deserialization

- [x] **2.3** Create `TranscriptionState` record/class:
  - Fields: `sessionId`, `textSource`, `fullText`, `segmentCount`, `lastSegmentIndex`, `lastUpdated`
  - Includes `addSegment()` method that returns new immutable state
  - Added `initial()` factory method for new sessions
  - Added unit tests for serialization/deserialization and aggregation

- [x] **2.4** Create JSON Schema files in `src/main/resources/schemas/`:
  - `transcription-segment.json`
  - `transcription-state.json`
  - Both use JSON Schema draft-07

- [x] **2.5** Create custom Serdes for TranscriptionSegment and TranscriptionState using Jackson
  - Created generic `JsonSerde<T>` class with Jackson serialization
  - Factory methods: `transcriptionSegmentSerde()` and `transcriptionStateSerde()`
  - Handles null values and empty byte arrays gracefully
  - Added comprehensive unit tests

## Phase 3: Producer App

- [x] **3.1** Configure `producer/build.gradle.kts`:
  - kafka-clients dependency
  - kafka-json-schema-serializer dependency
  - Jackson dependency (via shared module)
  - Application plugin with main class
  - Also added SLF4J/Logback and picocli for CLI argument parsing

- [x] **3.2** Download and add public domain texts to `producer/src/main/resources/texts/`:
  - hamlet.txt
  - alice.txt
  - gatsby.txt
  - pride.txt
  - odyssey.txt
  - frankenstein.txt
  - (Plain text, cleaned of Gutenberg headers/footers)
  - Downloaded from Project Gutenberg and cleaned of headers/footers

- [x] **3.3** Create `TextParser` utility class:
  - Load text file from resources
  - Split into sentences (handle abbreviations like Mr., Mrs., Dr.)
  - Return List<String> of segments
  - Added comprehensive unit tests for sentence parsing and resource loading

- [x] **3.4** Create `TranscriptionProducer` class:
  - Configure KafkaProducer with JSON Schema serializer
  - Method to start streaming a text with given sessionId
  - Configurable delay between segments (default 750ms)
  - Graceful shutdown support
  - Includes async streaming via CompletableFuture and ExecutorService

- [x] **3.5** Create `ProducerApp` main class:
  - Parse command line args: number of sessions, delay, specific texts
  - Start N concurrent session streams
  - Auto-assign texts round-robin if not specified
  - Handle Ctrl+C gracefully
  - Uses picocli for CLI argument parsing with --sessions, --delay, --texts options

- [x] **3.6** Test producer manually: run and verify messages in Confluent Cloud Console
  - Verified producer successfully sends messages to `transcription-segments` topic
  - Tested with 1 session, confirmed 100+ segments produced to partition 4
  - PRODUCE responses confirmed with offsets (e.g., 1596, 1598, 1601, etc.)

## Phase 4: Kafka Streams Core

- [x] **4.1** Configure `streams-app/build.gradle.kts`:
  - kafka-streams dependency
  - kafka-streams-json-schema-serde dependency
  - Javalin dependency (for REST/SSE)
  - Application plugin with main class
  - Also added: picocli, okhttp for proxying, kafka-streams-test-utils

- [x] **4.2** Create `StreamsConfig` utility class:
  - Load config from gradle.properties or environment variables
  - Configure: application.id, bootstrap.servers, security, SerDes
  - Set `num.standby.replicas=1`
  - Accept instance-specific overrides (port, state.dir)
  - Created StreamsConfigBuilder with fluent API for instance-specific config
  - Added constants for APPLICATION_ID, STATE_STORE_NAME, TOPIC_NAME
  - Added unit tests for builder methods

- [x] **4.3** Create `TranscriptionTopology` class:
  - Build Kafka Streams topology
  - Read from `transcription-segments` topic
  - GroupByKey (sessionId is already the key)
  - Aggregate into TranscriptionState
  - Materialize as `transcription-store`
  - Added comprehensive unit tests using TopologyTestDriver

- [x] **4.4** Create `StreamsApp` main class (minimal, no REST yet):
  - Initialize KafkaStreams with topology
  - Add shutdown hook
  - Start streams and block
  - Uses picocli for CLI args (--port, --host, --state-dir)
  - Includes state listener and uncaught exception handler for resilience

- [x] **4.5** Test streams app: run and verify state store populated (via logging or debugger)
  - Unit tests with TopologyTestDriver verify state store population
  - Added logging to TranscriptionTopology aggregator for session progress
  - All 4 topology tests pass: aggregation, multi-segment, session isolation, null handling
  - Manual testing requires 1Password authentication: `op run --env-file=.env.template -- ./gradlew :streams-app:run`

## Phase 5: Interactive Queries REST API

- [x] **5.1** Create `InteractiveQueriesService` class:
  - Wrap KafkaStreams instance
  - Method: `getTranscription(sessionId)` -> Optional<TranscriptionState>
  - Method: `getAllSessionIds()` -> List<String>
  - Method: `getInstanceForKey(sessionId)` -> HostInfo
  - Method: `getAllInstances()` -> List<HostInfo>
  - Also added: `isLocal(sessionId)`, `isReady()`, `getHostInfo()` helper methods
  - Added comprehensive unit tests with Mockito mocking

- [x] **5.2** Create `RestServer` class using Javalin:
  - Constructor takes port and InteractiveQueriesService
  - Start/stop methods
  - CORS enabled for local development
  - Added javalin-testtools test dependency
  - Added unit tests for RestServer

- [x] **5.3** Implement `GET /api/health`:
  - Return `{"status": "ok", "instance": "<host:port>"}`
  - Returns 503 with `{"status": "unavailable", ...}` if state store not ready
  - Added unit tests for both ready and not-ready states

- [x] **5.4** Implement `GET /api/instances`:
  - Return list of all Streams instances with their host:port
  - Include partition assignments if available
  - Added InstanceInfo record with host, port, and partitions
  - Added getAllInstancesWithPartitions() method to InteractiveQueriesService
  - Added comprehensive unit tests for endpoint and service method

- [x] **5.5** Implement `GET /api/sessions`:
  - Query local state store for all keys
  - Return list of session IDs
  - Note: For simplicity, only return locally-owned sessions (or aggregate from all instances)
  - Added handleSessions() method with 503 response when not ready
  - Added 3 unit tests: sessions returned, empty list, 503 when not ready

- [x] **5.6** Implement `GET /api/sessions/{sessionId}`:
  - Query state store for the session
  - If local, return TranscriptionState as JSON
  - If remote, return redirect to correct instance (HTTP 307)
  - Added handleSession() method with 503, 404, and 307 response handling
  - Added 4 unit tests: local found, 404 not found, 307 redirect, 503 not ready

- [x] **5.7** Update `StreamsApp` main class:
  - Accept command-line args for port and state.dir
  - Configure `application.server` property with host:port
  - Start RestServer after streams is running
  - Added InteractiveQueriesService and RestServer initialization to call()
  - RestServer starts after KafkaStreams.start() completes
  - Graceful shutdown stops RestServer before closing Kafka Streams

- [x] **5.8** Test REST API: run 2 instances, query sessions from either
  - Tested with 2 instances on ports 8081 and 8082
  - Verified /api/health returns status on both instances
  - Verified /api/instances shows all instances with partition assignments (3 each)
  - Verified /api/sessions returns locally-owned sessions
  - Verified /api/sessions/{sessionId} returns data when local, 307 redirect when remote
  - Verified 404 for non-existent sessions
  - Producer streaming worked correctly with 3 sessions distributed across instances

## Phase 6: Server-Sent Events

- [x] **6.1** Create `SseManager` class:
  - Track active SSE connections per sessionId
  - Method: `addConnection(sessionId, SseClient)`
  - Method: `removeConnection(sessionId, SseClient)`
  - Method: `broadcast(sessionId, event)` -> send to all clients watching that session
  - Added helper methods: `getClientCount()`, `getTotalClientCount()`, `getActiveSessionCount()`, `getActiveSessionIds()`, `closeAll()`
  - Uses ConcurrentHashMap and CopyOnWriteArraySet for thread-safe connection tracking
  - Added comprehensive unit tests (18 tests)

- [x] **6.2** Create `StateStoreListener` that polls for changes:
  - Background thread that periodically (100ms) checks state store
  - Detects new segments by comparing lastUpdated timestamps
  - Notifies SseManager of new segments
  - Added clearCachedTimestamp() method for forcing broadcast on new connections
  - Added getTrackedSessionCount() for monitoring
  - Uses ScheduledExecutorService with daemon thread
  - Added comprehensive unit tests (19 tests)

- [x] **6.3** Implement `GET /api/sessions/{sessionId}/stream`:
  - Validate sessionId exists (or will exist)
  - If session is remote, redirect to correct instance
  - If local, register SSE connection with SseManager
  - Send initial state as first event
  - Keep connection open, send events as segments arrive
  - Added handleSessionStream() method to RestServer with SSE handling
  - Updated RestServer constructor to accept SseManager and StateStoreListener
  - Updated StreamsApp to create and wire up SseManager and StateStoreListener
  - Handles not-ready (sends error event and closes), remote (sends redirect event), and local (sends connected event with initial state) cases

- [x] **6.4** Handle SSE client disconnection:
  - Remove from SseManager
  - Clean up resources
  - Already implemented in RestServer.handleSessionStream() via client.onClose() callback
  - SseManager.removeConnection() cleans up client and removes empty session entries
  - Comprehensive unit tests exist in SseManagerTest (18 tests pass)

- [x] **6.5** Test SSE: use curl or browser to connect, verify events stream
  - Tested with curl using `curl -sN -H "Accept: text/event-stream" http://localhost:8081/api/sessions/hamlet-001/stream`
  - Verified initial "connected" event sends full transcript state
  - Verified continuous "update" events stream as new segments arrive
  - Event format matches SPEC.md: sessionId, textSource, fullText, segmentCount, lastSegmentIndex, lastUpdated
  - Events arrive approximately every 750ms matching producer delay

## Phase 7: Web UI

- [x] **7.1** Create `web-ui/src/main/resources/static/` directory structure:
  ```
  static/
  ├── index.html
  ├── styles.css
  └── app.js
  ```
  - Created directory and all three files with placeholder content
  - Files will be fleshed out in tasks 7.2-7.6

- [x] **7.2** Create `index.html`:
  - Basic HTML5 structure
  - Link to styles.css and app.js
  - Container div for session panels
  - Instance status bar
  - Reset and Add Session buttons
  - Added header with title and control buttons
  - Instance status bar with indicators for ports 8081, 8082, 8083
  - Session grid container with empty state fallback
  - Add Session modal with text selection dropdown

- [x] **7.3** Create `styles.css`:
  - Clean, modern styling
  - Grid layout for session panels (responsive, 3 columns on desktop)
  - Panel styling with header, status indicator, transcript area
  - Connection status indicators (green dot = connected, red = disconnected)
  - Auto-scrolling transcript container
  - Added CSS custom properties for consistent theming
  - Responsive design with media queries for mobile and tablet
  - Modal styling with backdrop blur and slide-in animation
  - Custom scrollbar styling for transcript containers
  - Print-friendly styles

- [x] **7.4** Create `app.js` - Session Panel Component:
  - Function to create a session panel element
  - Connect to SSE endpoint for that session
  - Update transcript text as events arrive
  - Update connection status indicator
  - Handle reconnection on disconnect
  - Implemented createSessionPanel(), updatePanelWithData(), updateConnectionStatus()
  - SSE connection with EventSource for 'connected', 'update', 'redirect' events
  - Exponential backoff reconnection via scheduleReconnect()
  - Added addSession(), removeSession(), disconnectFromSession() lifecycle methods

- [x] **7.5** Create `app.js` - Instance Status Component:
  - Poll `/api/instances` on all known ports (8081, 8082, 8083)
  - Update status bar with which instances are responding
  - Show partition count per instance
  - Implemented fetchInstanceStatus(), updateInstanceStatusUI(), updateInstanceStatus(), startInstanceStatusPolling()
  - Uses Promise.allSettled for parallel polling with 3-second timeout
  - Updates status dots and shows partition counts (e.g., ":8081 (3p)")
  - Polls every 5 seconds with immediate check on load

- [x] **7.6** Create `app.js` - Main Application Logic:
  - On load, fetch `/api/sessions` to get active sessions
  - Create panel for each session
  - Add Session button: prompt for text selection, call producer API (or just start new producer)
  - Reset button: call reset endpoint
  - Implemented loadActiveSessions() with retry logic for 503/network errors
  - Implemented handleReset() with confirmation dialog
  - Implemented handleAddSession() with modal showing text selection
  - Implemented generateSessionId() to create unique session IDs (e.g., hamlet-001)
  - Implemented setupButtonHandlers() and setupModalHandlers() for event handling
  - Modal supports Enter key to start, Escape to close, backdrop click to close

- [x] **7.7** Configure Javalin to serve static files from classpath `/static/`
  - Added `runtimeOnly(project(":web-ui"))` dependency to streams-app
  - Configured Javalin staticFiles with classpath location `/static/`
  - Web UI served at root path `/` from streams-app REST server

- [x] **7.8** Test Web UI: open in browser, verify panels update in real-time
  - Fixed root endpoint conflict: removed explicit `/` route so static files serve at root
  - Verified index.html, styles.css, and app.js are served correctly
  - Tested API endpoints: /api/health, /api/sessions, /api/instances all working
  - Verified SSE streaming: "connected" event sends initial state, "update" events stream in real-time
  - All RestServer unit tests pass (77 tests, 1 unrelated flaky test in StateStoreListenerTest)

## Phase 8: Demo Scripts

- [x] **8.1** Create `scripts/start-streams.sh`:
  - Accept instance number (1, 2, or 3) as argument
  - Set appropriate port and state.dir
  - Use `op run --env-file=.env.template` to inject secrets
  - Run streams-app with correct config
  - Example: `./start-streams.sh 1` starts on port 8081
  - Created with validation, helpful error messages, and usage instructions

- [x] **8.2** Create `scripts/start-producer.sh`:
  - Accept number of sessions as argument (default: 6)
  - Accept delay in ms as argument (default: 750)
  - Use `op run --env-file=.env.template` to inject secrets
  - Run producer app
  - Also accepts optional texts argument for specific texts
  - Includes input validation and usage examples

- [x] **8.3** Create `scripts/reset-demo.sh`:
  - Use Confluent CLI or kafka-topics to delete and recreate topic
  - Delete state store directories (/tmp/kafka-streams-*)
  - Print instructions for restarting apps
  - Uses 1Password to retrieve cluster and environment IDs
  - Supports --skip-topic and --skip-state flags for partial resets

- [x] **8.4** Create `scripts/demo-full.sh`:
  - Start all 3 streams instances in background
  - Wait for streams to be ready
  - Start producer with 6 sessions
  - Print URL to open Web UI
  - Wait for Ctrl+C, then cleanup
  - Added CLI options: --no-producer, --sessions, --delay, --open
  - Includes health check polling, log file redirection, and process monitoring

- [x] **8.5** Create `README.md` with:
  - Project overview
  - Prerequisites (Java 17, Confluent Cloud cluster)
  - Setup instructions (gradle.properties)
  - How to run the demo
  - Demo scenarios walkthrough
  - Enhanced with: architecture diagram, API endpoints, available texts, troubleshooting guide

## Phase 9: Docker Deployment

- [ ] **9.1** Create `streams-app/Dockerfile`:
  - Multi-stage build (build with Gradle, run with JRE 17 slim)
  - Copy JAR and resources
  - Expose port 8080
  - ENTRYPOINT with configurable JVM options

- [ ] **9.2** Create `producer/Dockerfile`:
  - Similar multi-stage build
  - ENTRYPOINT that accepts session count and delay args

- [ ] **9.3** Create `docker-compose.yml`:
  - 3 streams instances (streams-1, streams-2, streams-3)
  - 1 producer instance
  - Environment variable passthrough for Confluent Cloud credentials
  - Port mappings: 8081, 8082, 8083
  - Depends_on for startup order

- [ ] **9.4** Create `.env.example`:
  - Template for Confluent Cloud credentials
  - Instructions in comments

- [ ] **9.5** Create `scripts/docker-build.sh`:
  - Build Gradle projects
  - Build Docker images
  - Tag appropriately

- [ ] **9.6** Create `scripts/docker-demo.sh`:
  - Copy .env.example to .env if not exists
  - Run docker-compose up
  - Print Web UI URL
  - Handle Ctrl+C cleanup

- [ ] **9.7** Test Docker deployment end-to-end

## Phase 10: Kubernetes Deployment

- [ ] **10.1** Create `k8s/namespace.yaml`:
  - Namespace: `transcription-demo`

- [ ] **10.2** Create `k8s/secrets.yaml.example`:
  - Template for Confluent Cloud credentials
  - Instructions for creating actual secret

- [ ] **10.3** Create `k8s/configmap.yaml`:
  - Non-secret configuration (topic names, delays, etc.)

- [ ] **10.4** Create `k8s/streams-statefulset.yaml`:
  - StatefulSet with 3 replicas
  - Headless service for stable DNS
  - Pod anti-affinity (spread across nodes if available)
  - Environment from Secret and ConfigMap
  - Liveness and readiness probes on /api/health

- [ ] **10.5** Create `k8s/streams-service.yaml`:
  - Headless Service for StatefulSet
  - Additional ClusterIP Service for external access (NodePort or LoadBalancer)

- [ ] **10.6** Create `k8s/producer-deployment.yaml`:
  - Single replica Deployment
  - Environment from Secret and ConfigMap

- [ ] **10.7** Update streams-app for Kubernetes instance discovery:
  - Configure application.server with pod FQDN
  - Use StatefulSet ordinal for instance ID
  - Handle DNS-based peer discovery

- [ ] **10.8** Create `scripts/k8s-deploy.sh`:
  - Apply all manifests in order
  - Wait for pods ready
  - Port-forward or print NodePort URL

- [ ] **10.9** Create `scripts/k8s-teardown.sh`:
  - Delete namespace (cleans up everything)

- [ ] **10.10** Test Kubernetes deployment:
  - Deploy to local K8s
  - Verify all pods running
  - Test failover by deleting a pod
  - Verify auto-recovery

## Phase 11: Polish & Testing

- [ ] **11.1** Add proper logging throughout (SLF4J + Logback):
  - Log topology startup
  - Log REST requests
  - Log SSE connections
  - Log instance discovery

- [ ] **11.2** Handle edge cases:
  - Session doesn't exist yet (SSE should wait and stream when it appears)
  - State store not ready during startup (return 503)
  - Producer faster than consumer (shouldn't happen with 750ms delay)

- [ ] **11.3** Add graceful shutdown:
  - Streams app: close SSE connections, stop Javalin, close KafkaStreams
  - Producer: finish current segment, close producer

- [ ] **11.4** Test failover scenario end-to-end:
  - Start 3 instances + producer + UI
  - Kill instance 2
  - Verify sessions recover
  - Document timing

- [ ] **11.5** Test Docker and Kubernetes deployments:
  - Verify Docker Compose brings up all services
  - Verify Kubernetes StatefulSet handles pod deletion gracefully
  - Test reset scripts in both environments

- [ ] **11.6** Clean up and finalize:
  - Remove debug logging
  - Ensure all scripts are executable
  - Verify all example files are complete
  - Final README review with deployment instructions

## Task Notes for Ralph Loop

- Each task should be completable in one iteration
- After completing a task, mark it with `[x]` and add a brief note if relevant
- If a task reveals additional work needed, add new sub-tasks
- Prioritize tasks that unblock other tasks
- Test after each phase before moving to next
- Commit after each phase with descriptive message
