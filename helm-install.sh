#!/bin/bash
set -e

RELEASE="python-kafka-test"
NAMESPACE="python-kafka-test"
CHART="$(dirname "$0")/chart"

kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -

helm upgrade --install "$RELEASE" "$CHART" \
    --namespace "$NAMESPACE" \
    "$@"
