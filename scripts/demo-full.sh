#!/bin/bash
#
# Run the full transcription streaming demo
#
# This script:
# 1. Starts all 3 Kafka Streams instances in the background
# 2. Waits for all instances to be ready
# 3. Starts the producer with 6 sessions
# 4. Opens the Web UI (optional)
# 5. Waits for Ctrl+C, then cleans up all processes
#
# Prerequisites:
# - Java 17
# - 1Password CLI logged in (op signin)
# - Confluent Cloud cluster configured
#
# Usage: ./demo-full.sh [--no-producer] [--sessions N] [--delay MS] [--open]
#   --no-producer: Skip starting the producer
#   --sessions N:  Number of producer sessions (default: 6)
#   --delay MS:    Delay between segments in ms (default: 750)
#   --open:        Open the Web UI in the default browser

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Ports for the three streams instances
PORTS=(8081 8082 8083)

# Process IDs for cleanup
STREAMS_PIDS=()
PRODUCER_PID=""

# Default options
START_PRODUCER=true
SESSIONS=6
DELAY_MS=750
OPEN_BROWSER=false

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --no-producer)
            START_PRODUCER=false
            shift
            ;;
        --sessions)
            SESSIONS="$2"
            shift 2
            ;;
        --delay)
            DELAY_MS="$2"
            shift 2
            ;;
        --open)
            OPEN_BROWSER=true
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [--no-producer] [--sessions N] [--delay MS] [--open]"
            echo ""
            echo "Options:"
            echo "  --no-producer  Skip starting the producer"
            echo "  --sessions N   Number of producer sessions (default: 6)"
            echo "  --delay MS     Delay between segments in ms (default: 750)"
            echo "  --open         Open the Web UI in the default browser"
            echo ""
            echo "This script starts the full demo and cleans up on Ctrl+C."
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

# Cleanup function
cleanup() {
    # Prevent re-entrancy - ignore signals during cleanup
    trap '' SIGINT SIGTERM

    echo ""
    echo "=========================================="
    echo "Shutting down demo..."
    echo "=========================================="

    # The op run -> gradle -> java chain doesn't propagate signals well,
    # so we use pkill to reliably kill all related processes
    echo "Stopping all demo processes..."

    # Get our own PID to exclude from kills
    local MY_PID=$$

    # Kill Java/Gradle processes (more specific patterns to avoid killing this script)
    pkill -TERM -f "gradlew.*transcription-streaming" 2>/dev/null || true
    pkill -TERM -f "java.*transcription-streaming" 2>/dev/null || true
    pkill -TERM -f "op run.*transcription-streaming" 2>/dev/null || true

    # Brief wait for graceful shutdown
    sleep 1

    # Force kill any remaining processes
    pkill -9 -f "gradlew.*transcription-streaming" 2>/dev/null || true
    pkill -9 -f "java.*transcription-streaming" 2>/dev/null || true
    pkill -9 -f "op run.*transcription-streaming" 2>/dev/null || true

    # Verify all processes are dead, retry if needed
    for attempt in 1 2 3; do
        # Check for Java processes from this project (exclude this script)
        if pgrep -f "java.*transcription-streaming" > /dev/null 2>&1; then
            echo "  Processes still running, force killing (attempt $attempt)..."
            pkill -9 -f "java.*transcription-streaming" 2>/dev/null || true
            sleep 1
        else
            break
        fi
    done

    # Wait for our tracked PIDs (in case any are still around)
    for pid in "${STREAMS_PIDS[@]}"; do
        if [ -n "$pid" ]; then
            wait "$pid" 2>/dev/null || true
        fi
    done
    if [ -n "$PRODUCER_PID" ]; then
        wait "$PRODUCER_PID" 2>/dev/null || true
    fi

    echo ""
    echo "Demo stopped. Goodbye!"
    exit 0
}

# Set up trap for Ctrl+C
trap cleanup SIGINT SIGTERM

# Function to check if an instance is ready
check_instance_ready() {
    local port=$1
    local response
    response=$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:${port}/api/health" 2>/dev/null) || return 1
    [ "$response" = "200" ]
}

# Function to wait for an instance to be ready
wait_for_instance() {
    local port=$1
    local max_attempts=60
    local attempt=0

    while [ $attempt -lt $max_attempts ]; do
        if check_instance_ready "$port"; then
            return 0
        fi
        attempt=$((attempt + 1))
        sleep 1
    done

    return 1
}

echo "=========================================="
echo "Transcription Streaming Demo"
echo "=========================================="
echo ""
echo "Starting 3 Kafka Streams instances..."
echo ""

cd "$PROJECT_DIR"

# Start all streams instances in background
for i in 1 2 3; do
    PORT=$((8080 + i))
    STATE_DIR="/tmp/kafka-streams-${i}"
    LOG_FILE="/tmp/streams-${i}.log"

    echo "Starting instance $i on port $PORT..."

    # Start in background, redirect output to log file
    op run --env-file=.env.template -- \
        ./gradlew :streams-app:run --args="--port ${PORT} --state-dir ${STATE_DIR}" \
        > "$LOG_FILE" 2>&1 &

    STREAMS_PIDS+=($!)
    echo "  Started (PID $!, log: $LOG_FILE)"
done

echo ""
echo "Waiting for instances to be ready..."
echo "(This may take a minute while Kafka Streams initializes)"
echo ""

# Wait for all instances to be ready
all_ready=true
for port in "${PORTS[@]}"; do
    printf "  Waiting for :$port..."
    if wait_for_instance "$port"; then
        echo " Ready!"
    else
        echo " TIMEOUT"
        all_ready=false
    fi
done

if [ "$all_ready" = false ]; then
    echo ""
    echo "WARNING: Not all instances are ready. Check logs in /tmp/streams-*.log"
    echo "Continuing anyway..."
fi

echo ""
echo "=========================================="
echo "All Streams instances running!"
echo "=========================================="
echo ""

# Start producer if requested
if [ "$START_PRODUCER" = true ]; then
    echo "Starting producer with $SESSIONS sessions (delay: ${DELAY_MS}ms)..."

    PRODUCER_LOG="/tmp/producer.log"

    op run --env-file=.env.template -- \
        ./gradlew :producer:run --args="--sessions ${SESSIONS} --delay ${DELAY_MS}" \
        > "$PRODUCER_LOG" 2>&1 &

    PRODUCER_PID=$!
    echo "  Started (PID $PRODUCER_PID, log: $PRODUCER_LOG)"
    echo ""
fi

# Open browser if requested
if [ "$OPEN_BROWSER" = true ]; then
    echo "Opening Web UI in browser..."
    if command -v open &> /dev/null; then
        open "http://localhost:8081"
    elif command -v xdg-open &> /dev/null; then
        xdg-open "http://localhost:8081"
    else
        echo "  Could not detect browser opener. Please open manually."
    fi
    echo ""
fi

echo "=========================================="
echo "Demo is running!"
echo "=========================================="
echo ""
echo "  Web UI:    http://localhost:8081"
echo "  Instance 1: http://localhost:8081/api/health"
echo "  Instance 2: http://localhost:8082/api/health"
echo "  Instance 3: http://localhost:8083/api/health"
echo ""
echo "  Logs:"
echo "    Streams 1: /tmp/streams-1.log"
echo "    Streams 2: /tmp/streams-2.log"
echo "    Streams 3: /tmp/streams-3.log"
if [ "$START_PRODUCER" = true ]; then
    echo "    Producer:  /tmp/producer.log"
fi
echo ""
echo "Press Ctrl+C to stop the demo..."
echo ""

# Wait indefinitely (cleanup will be called on Ctrl+C)
# Disable set -e for the wait loop since sleep returns non-zero on SIGINT
set +e
while true; do
    sleep 1 || true

    # Check if any critical process has died
    for i in "${!STREAMS_PIDS[@]}"; do
        pid="${STREAMS_PIDS[$i]}"
        if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
            echo "WARNING: Streams instance $((i+1)) has stopped unexpectedly"
            echo "Check log: /tmp/streams-$((i+1)).log"
            STREAMS_PIDS[$i]=""
        fi
    done

    if [ "$START_PRODUCER" = true ] && [ -n "$PRODUCER_PID" ]; then
        if ! kill -0 "$PRODUCER_PID" 2>/dev/null; then
            echo "INFO: Producer has finished"
            PRODUCER_PID=""
        fi
    fi
done
