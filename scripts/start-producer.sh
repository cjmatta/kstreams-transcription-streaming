#!/bin/bash
#
# Start the transcription producer for the demo
#
# Usage: ./start-producer.sh [sessions] [delay_ms] [texts]
#   sessions:  Number of concurrent sessions to stream (default: 6)
#   delay_ms:  Delay in milliseconds between segments (default: 750)
#   texts:     Comma-separated list of texts to stream (optional)
#              Options: hamlet, alice, gatsby, pride, odyssey, frankenstein
#
# Examples:
#   ./start-producer.sh              # 6 sessions, 750ms delay, all texts
#   ./start-producer.sh 3            # 3 sessions, 750ms delay
#   ./start-producer.sh 2 500        # 2 sessions, 500ms delay
#   ./start-producer.sh 2 750 hamlet,alice  # 2 sessions with specific texts

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Defaults
SESSIONS=${1:-6}
DELAY_MS=${2:-750}
TEXTS=${3:-}

# Validate sessions is a positive number
if ! [[ "$SESSIONS" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: Sessions must be a positive integer"
    echo "Usage: $0 [sessions] [delay_ms] [texts]"
    exit 1
fi

# Validate delay is a positive number
if ! [[ "$DELAY_MS" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: Delay must be a positive integer (milliseconds)"
    echo "Usage: $0 [sessions] [delay_ms] [texts]"
    exit 1
fi

echo "Starting Transcription Producer"
echo "  Sessions: ${SESSIONS}"
echo "  Delay: ${DELAY_MS}ms"
if [ -n "$TEXTS" ]; then
    echo "  Texts: ${TEXTS}"
else
    echo "  Texts: all (round-robin)"
fi
echo ""

cd "$PROJECT_DIR"

# Build the args string
ARGS="--sessions ${SESSIONS} --delay ${DELAY_MS}"
if [ -n "$TEXTS" ]; then
    ARGS="${ARGS} --texts ${TEXTS}"
fi

# Run producer with op run to inject secrets from 1Password
op run --env-file=.env.template -- \
    ./gradlew :producer:run --args="${ARGS}"
