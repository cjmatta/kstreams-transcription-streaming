#!/bin/bash
#
# Start a Kafka Streams instance for the transcription demo
#
# Usage: ./start-streams.sh [instance_number]
#   instance_number: 1, 2, or 3 (default: 1)
#
# Each instance runs on a different port:
#   Instance 1: port 8081, state dir /tmp/kafka-streams-1
#   Instance 2: port 8082, state dir /tmp/kafka-streams-2
#   Instance 3: port 8083, state dir /tmp/kafka-streams-3

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Default to instance 1
INSTANCE=${1:-1}

# Validate instance number
if [[ ! "$INSTANCE" =~ ^[123]$ ]]; then
    echo "Error: Instance number must be 1, 2, or 3"
    echo "Usage: $0 [instance_number]"
    exit 1
fi

# Calculate port and state directory
PORT=$((8080 + INSTANCE))
STATE_DIR="/tmp/kafka-streams-${INSTANCE}"

echo "Starting Kafka Streams instance ${INSTANCE}"
echo "  Port: ${PORT}"
echo "  State dir: ${STATE_DIR}"
echo ""

cd "$PROJECT_DIR"

# Run streams-app with op run to inject secrets from 1Password
op run --env-file=.env.template -- \
    ./gradlew :streams-app:run --args="--port ${PORT} --state-dir ${STATE_DIR}"
