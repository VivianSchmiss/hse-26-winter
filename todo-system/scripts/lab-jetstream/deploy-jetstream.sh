
#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

CLUSTER="${CLUSTER:-todo-lecture}"
CONTEXT="kind-$CLUSTER"
BASE_URL="${BASE_URL:-http://localhost:8080}"

echo "========================================"
echo "  Deploying NATS JetStream"
echo "========================================"

helm --kube-context "$CONTEXT" \
    upgrade --install todo-system helm/todo-system \
    --namespace todo \
    --create-namespace \
    -f helm/environments/kind.yaml \
    -f helm/environments/jetstream.yaml \
    --set activityService.replicas=2 \
    --wait --timeout 10m \
    --rollback-on-failure

kubectl --context "$CONTEXT" \
    -n todo get pods

kubectl --context "$CONTEXT" \
    -n messaging get pods

echo
echo "JetStream deployment completed."
echo "Frontend: $BASE_URL"
