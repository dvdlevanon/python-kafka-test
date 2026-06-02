#!/bin/bash
set -e

RELEASE="python-kafka-test"
NAMESPACE="python-kafka-test"

helm uninstall "$RELEASE" --namespace "$NAMESPACE"
