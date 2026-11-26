#!/usr/bin/env bash
# Builds the five images and loads them into Minikube, so Knative can run them
# with imagePullPolicy: Never and no registry.
#
# The dev.local/ prefix matters. Knative resolves an image tag to a digest
# against the registry before the kubelet ever sees imagePullPolicy, so a plain
# local tag dies with a 401 from docker.io. Knative skips that resolution for
# dev.local/, ko.local/ and kind.local/.
set -euo pipefail

PROFILE="${MINIKUBE_PROFILE:-minikube}"
TAG="${IMAGE_TAG:-dev}"
SERVICES_DIR="$(cd "$(dirname "$0")/../services" && pwd)"

for svc in measurement-api storage-function analytics-function report-function error-logger-function; do
  echo "==> Building dev.local/${svc}:${TAG}"
  # Each service has its own Dockerfile in its package: storage-function -> storage_function/.
  docker build -f "${SERVICES_DIR}/${svc//-/_}/Dockerfile" -t "dev.local/${svc}:${TAG}" "${SERVICES_DIR}"
  echo "==> Loading dev.local/${svc}:${TAG} into minikube profile ${PROFILE}"
  minikube -p "${PROFILE}" image load "dev.local/${svc}:${TAG}"
done

echo "==> Loaded images:"
minikube -p "${PROFILE}" image ls | grep dev.local
