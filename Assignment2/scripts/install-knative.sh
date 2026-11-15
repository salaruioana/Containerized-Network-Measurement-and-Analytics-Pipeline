#!/usr/bin/env bash
# Installs Knative Serving + Kourier + Knative Eventing (MT channel broker)
# into the current kubectl context. Versions are pinned so every machine
# installs the same thing.
set -euo pipefail

SERVING_VERSION="knative-v1.22.1"
EVENTING_VERSION="knative-v1.22.2"
KOURIER_VERSION="knative-v1.22.1"

# Patching Knative configmaps goes through the serving webhook, which needs
# a few seconds to become reachable AFTER its pod already reports Ready.
# Without the retry the patch dies with "connection refused".
patch_with_retry() {
  local attempts=0 err=""
  until err=$(kubectl patch "$@" 2>&1 >/dev/null); do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 12 ]; then
      echo "ERROR: kubectl patch $* still failing after ${attempts} attempts:" >&2
      echo "  $err" >&2
      exit 1
    fi
    echo "    webhook not ready yet, retrying in 5s (${attempts}/12)"
    sleep 5
  done
}

# `kubectl wait --all` exits 1 with "no matching resources found" when the
# Deployments have not created their pods yet - same race class as the
# webhook patches above, same fix: retry until the pods exist.
wait_for_pods_ready() {
  local ns="$1" attempts=0
  until kubectl wait --for=condition=Ready pods --all -n "$ns" --timeout=300s 2>/dev/null; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 12 ]; then
      echo "ERROR: pods in ${ns} still not Ready after ${attempts} attempts" >&2
      exit 1
    fi
    echo "    pods in ${ns} not created yet, retrying in 5s (${attempts}/12)"
    sleep 5
  done
}

echo "==> Installing Knative Serving ${SERVING_VERSION}"
kubectl apply -f "https://github.com/knative/serving/releases/download/${SERVING_VERSION}/serving-crds.yaml"
kubectl apply -f "https://github.com/knative/serving/releases/download/${SERVING_VERSION}/serving-core.yaml"
wait_for_pods_ready knative-serving

echo "==> Installing Kourier ${KOURIER_VERSION} and making it the default ingress"
kubectl apply -f "https://github.com/knative-extensions/net-kourier/releases/download/${KOURIER_VERSION}/kourier.yaml"
patch_with_retry configmap/config-network -n knative-serving --type merge \
  --patch '{"data":{"ingress-class":"kourier.ingress.networking.knative.dev"}}'
wait_for_pods_ready kourier-system

echo "==> Setting service domain to example.com (Host-header routing, no DNS needed)"
patch_with_retry configmap/config-domain -n knative-serving --type merge \
  --patch '{"data":{"example.com":""}}'

echo "==> Installing Knative Eventing ${EVENTING_VERSION}"
kubectl apply -f "https://github.com/knative/eventing/releases/download/${EVENTING_VERSION}/eventing-crds.yaml"
kubectl apply -f "https://github.com/knative/eventing/releases/download/${EVENTING_VERSION}/eventing-core.yaml"
kubectl apply -f "https://github.com/knative/eventing/releases/download/${EVENTING_VERSION}/in-memory-channel.yaml"
kubectl apply -f "https://github.com/knative/eventing/releases/download/${EVENTING_VERSION}/mt-channel-broker.yaml"
wait_for_pods_ready knative-eventing

echo "==> Done. Verify with:"
echo "    kubectl get pods -A | grep -E 'knative|kourier'"
