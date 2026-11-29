#!/usr/bin/env bash
set -euo pipefail

SCENARIO="${1:-scenario-3-policies}"
IMAGE="${2:-}"
if [[ ! "$IMAGE" =~ :[0-9a-f]{40}$ ]]; then
  echo "Usage: ./deploy.sh <scenario> <image-with-full-commit-sha-tag>" >&2
  echo "Example: ./deploy.sh scenario-3-policies ghcr.io/org/repo/dbp-platform:<40-char-sha>" >&2
  exit 2
fi
case "$SCENARIO" in
  scenario-1-none|scenario-2-resources|scenario-3-policies|scenario-3a-spread|\
  scenario-3b-plus-anti-affinity|scenario-3c-plus-affinity|scenario-3d-plus-taint|single-node) ;;
  *) echo "Unknown scenario: $SCENARIO" >&2; exit 2 ;;
esac

ROOT="$(cd "$(dirname "$0")" && pwd)"
kubectl apply -f "$ROOT/k8s/base/namespace.yaml"
if ! kubectl -n dbp get secret postgres-credentials >/dev/null 2>&1; then
  password="$(openssl rand -hex 24)"
  kubectl -n dbp create secret generic postgres-credentials \
    --from-literal=POSTGRES_DB=dbp \
    --from-literal=POSTGRES_USER=dbp \
    --from-literal="POSTGRES_PASSWORD=$password"
fi

kubectl kustomize "$ROOT/k8s/overlays/$SCENARIO" \
  | sed "s#dbp-platform:SHA#$IMAGE#g" \
  | kubectl apply -f -
kubectl -n dbp rollout status statefulset/postgres --timeout=300s
for deployment in api redis validate clean dedupe stats anomaly sort report join; do
  kubectl -n dbp rollout status "deployment/$deployment" --timeout=300s
done
kubectl -n dbp get pods -o wide --show-labels
echo "Scenario $SCENARIO deployed with $IMAGE"
