
#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

CLUSTER="${CLUSTER:-todo-lecture}"
CONTEXT="kind-$CLUSTER"
BASE_URL="${BASE_URL:-http://localhost:8080}"

echo "========================================"
echo "  Deploying Core NATS Baseline"
echo "========================================"

helm --kube-context "$CONTEXT" \
    upgrade --install todo-system helm/todo-system \
    --namespace todo \
    --create-namespace \
    -f helm/environments/kind.yaml \
    --set todoService.image.tag=0.3.0 \
    --set activityService.image.tag=0.3.0 \
    --set activityService.replicas=2 \
    --wait --timeout 10m \
    --rollback-on-failure

kubectl --context "$CONTEXT" \
    -n todo get pods

echo
echo "Core NATS baseline deployed."
echo "Frontend: $BASE_URL"
