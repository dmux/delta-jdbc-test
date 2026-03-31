#!/usr/bin/env bash
# run_test.sh — Spin up the E2E test environment for delta-io/delta#5178
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Resolve Docker socket (Docker Desktop on macOS uses a non-standard path)
if [ -S "/Users/$USER/.docker/run/docker.sock" ]; then
    export DOCKER_HOST="unix:///Users/$USER/.docker/run/docker.sock"
elif [ -S "/var/run/docker.sock" ]; then
    export DOCKER_HOST="unix:///var/run/docker.sock"
fi

cleanup() {
    echo ""
    echo ">>> Tearing down containers..."
    docker compose --profile test down --volumes --remove-orphans 2>/dev/null || true
}
trap cleanup EXIT

echo ">>> Building spark-client image..."
docker compose build spark-client

echo ">>> Starting postgres..."
docker compose up -d postgres

echo -n ">>> Waiting for postgres to be healthy "
for i in $(seq 1 30); do
    status=$(docker compose ps -q postgres 2>/dev/null \
        | xargs -r docker inspect --format='{{.State.Health.Status}}' 2>/dev/null \
        || echo "unknown")
    if [ "$status" = "healthy" ]; then
        echo " OK"
        break
    fi
    sleep 3
    echo -n "."
done

echo ""
echo ">>> Running integration tests..."
docker compose --profile test run --rm spark-client
EXIT_CODE=$?

if [ $EXIT_CODE -eq 0 ]; then
    echo ""
    echo "=== ALL INTEGRATION TESTS PASSED ==="
else
    echo ""
    echo "=== INTEGRATION TESTS FAILED (exit $EXIT_CODE) ==="
fi

exit $EXIT_CODE
