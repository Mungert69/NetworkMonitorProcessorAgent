#!/usr/bin/env bash
set -euo pipefail

BUILDER_NAME="multiarch-builder"
BUILDER_CONTAINER="buildx_buildkit_${BUILDER_NAME}0"
BUILDER_VOLUME="buildx_buildkit_${BUILDER_NAME}0_state"

echo "=== Docker disk usage before cleanup ==="
docker system df -v || true
echo

echo "=== Current buildx builders ==="
docker buildx ls || true
echo

echo "=== Switching to default builder ==="
docker buildx use default || true
echo

echo "=== Removing buildx builder: ${BUILDER_NAME} ==="
docker buildx rm "${BUILDER_NAME}" || true
echo

echo "=== Removing stopped BuildKit container if still present ==="
if docker ps -a --format '{{.Names}}' | grep -qx "${BUILDER_CONTAINER}"; then
    docker rm -f "${BUILDER_CONTAINER}" || true
else
    echo "Container ${BUILDER_CONTAINER} not found"
fi
echo

echo "=== Removing BuildKit state volume if still present ==="
if docker volume ls --format '{{.Name}}' | grep -qx "${BUILDER_VOLUME}"; then
    docker volume rm "${BUILDER_VOLUME}" || true
else
    echo "Volume ${BUILDER_VOLUME} not found"
fi
echo

echo "=== Pruning dangling Docker objects ==="
docker builder prune -f || true
docker container prune -f || true
docker image prune -f || true
echo

echo "=== Docker disk usage after cleanup ==="
docker system df -v || true
