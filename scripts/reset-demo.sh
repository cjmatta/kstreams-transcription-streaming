#!/bin/bash
#
# Reset the transcription streaming demo
#
# This script:
# 1. Deletes and recreates the transcription-segments topic in Confluent Cloud
# 2. Clears local Kafka Streams state directories
#
# Prerequisites:
# - Confluent CLI installed and logged in (confluent login)
# - Access to the transcription-demo cluster
# - 1Password CLI for secrets (or set environment variables manually)
#
# Usage: ./reset-demo.sh [--skip-topic] [--skip-state]
#   --skip-topic: Skip topic deletion/recreation
#   --skip-state: Skip state directory cleanup

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Topic configuration
TOPIC_NAME="transcription-segments"
PARTITIONS=6
RETENTION_MS=86400000

# State directories
STATE_DIRS=(
    "/tmp/kafka-streams-1"
    "/tmp/kafka-streams-2"
    "/tmp/kafka-streams-3"
)

# Parse arguments
SKIP_TOPIC=false
SKIP_STATE=false

for arg in "$@"; do
    case $arg in
        --skip-topic)
            SKIP_TOPIC=true
            shift
            ;;
        --skip-state)
            SKIP_STATE=true
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [--skip-topic] [--skip-state]"
            echo ""
            echo "Options:"
            echo "  --skip-topic  Skip topic deletion/recreation"
            echo "  --skip-state  Skip state directory cleanup"
            echo ""
            exit 0
            ;;
    esac
done

echo "=========================================="
echo "Transcription Demo Reset"
echo "=========================================="
echo ""

# Check for Confluent CLI
if ! command -v confluent &> /dev/null; then
    echo "Error: Confluent CLI is not installed"
    echo "Install it from: https://docs.confluent.io/confluent-cli/current/install.html"
    exit 1
fi

# Step 1: Clear local state directories
if [ "$SKIP_STATE" = false ]; then
    echo "Step 1: Clearing local state directories..."
    for dir in "${STATE_DIRS[@]}"; do
        if [ -d "$dir" ]; then
            echo "  Removing $dir"
            rm -rf "$dir"
        else
            echo "  $dir (not present)"
        fi
    done
    echo "  Done!"
    echo ""
else
    echo "Step 1: Skipping state directory cleanup (--skip-state)"
    echo ""
fi

# Step 2: Delete and recreate topic
if [ "$SKIP_TOPIC" = false ]; then
    echo "Step 2: Deleting and recreating topic '$TOPIC_NAME'..."

    # Get cluster and environment IDs from 1Password
    echo "  Loading credentials from 1Password..."

    CLUSTER_ID=$(op read "op://Employee/transcription-demo/cluster-id" 2>/dev/null) || {
        echo "  Error: Could not read cluster-id from 1Password"
        echo "  Make sure you're logged into 1Password CLI: op signin"
        exit 1
    }

    ENVIRONMENT_ID=$(op read "op://Employee/transcription-demo/environment-id" 2>/dev/null) || {
        echo "  Error: Could not read environment-id from 1Password"
        exit 1
    }

    echo "  Cluster: $CLUSTER_ID"
    echo "  Environment: $ENVIRONMENT_ID"

    # Set the context
    echo "  Setting Confluent CLI context..."
    confluent environment use "$ENVIRONMENT_ID" > /dev/null 2>&1 || {
        echo "  Error: Could not set environment. Make sure you're logged in: confluent login"
        exit 1
    }
    confluent kafka cluster use "$CLUSTER_ID" > /dev/null 2>&1 || {
        echo "  Error: Could not set cluster"
        exit 1
    }

    # Delete the main topic (ignore error if it doesn't exist)
    echo "  Deleting topic '$TOPIC_NAME'..."
    confluent kafka topic delete "$TOPIC_NAME" --force 2>/dev/null || {
        echo "  Topic did not exist or could not be deleted (this is OK)"
    }

    # Delete the changelog topic (Kafka Streams state store)
    CHANGELOG_TOPIC="transcription-streams-transcription-store-changelog"
    echo "  Deleting changelog topic '$CHANGELOG_TOPIC'..."
    confluent kafka topic delete "$CHANGELOG_TOPIC" --force 2>/dev/null || {
        echo "  Changelog topic did not exist or could not be deleted (this is OK)"
    }

    # Reset consumer group offsets
    echo "  Resetting consumer group 'transcription-streams'..."
    confluent kafka consumer group describe transcription-streams > /dev/null 2>&1 && {
        # Consumer group exists, delete it to reset offsets
        confluent kafka consumer group delete transcription-streams 2>/dev/null || true
    }

    # Wait a moment for deletions to propagate
    echo "  Waiting for deletions to propagate..."
    sleep 5

    # Recreate the main topic
    echo "  Creating topic '$TOPIC_NAME' with $PARTITIONS partitions..."
    confluent kafka topic create "$TOPIC_NAME" \
        --partitions "$PARTITIONS" \
        --config "cleanup.policy=delete" \
        --config "retention.ms=$RETENTION_MS" || {
        echo "  Error: Could not create topic"
        exit 1
    }

    echo "  Topics recreated successfully!"
    echo ""
else
    echo "Step 2: Skipping topic deletion/recreation (--skip-topic)"
    echo ""
fi

# Summary
echo "=========================================="
echo "Reset Complete!"
echo "=========================================="
echo ""
echo "To restart the demo:"
echo ""
echo "  1. Start streams instances (in separate terminals):"
echo "     ./scripts/start-streams.sh 1"
echo "     ./scripts/start-streams.sh 2"
echo "     ./scripts/start-streams.sh 3"
echo ""
echo "  2. Start the producer:"
echo "     ./scripts/start-producer.sh 6"
echo ""
echo "  3. Open the Web UI:"
echo "     http://localhost:8081"
echo ""
