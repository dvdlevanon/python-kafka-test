#!/bin/bash
set -e

IMAGE="dvdlevanon/python-kafka-test"
TAG="${1:-latest}"

cd "$(dirname "$0")"

docker build -t "$IMAGE:$TAG" .
docker push "$IMAGE:$TAG"

if [ "$TAG" != "latest" ]; then
    docker tag "$IMAGE:$TAG" "$IMAGE:latest"
    docker push "$IMAGE:latest"
fi

echo "pushed $IMAGE:$TAG"
