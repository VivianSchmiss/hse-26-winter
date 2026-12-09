
#!/usr/bin/env bash

set -euo pipefail

# Always run from the todo-system directory.
cd "$(dirname "$0")/../.."

CLUSTER="${CLUSTER:-todo-lecture}"
CONTEXT="kind-$CLUSTER"
KIND_CONFIG="${KIND_CONFIG:-infra/kind/kind-config.yaml}"
NATS_CHART_VERSION="2.15.3"
APP_VERSION="0.3.0"

echo "========================================"
echo "  NATS JetStream Lab - Setup"
echo "========================================"

echo
echo "[1/8] Checking required tools..."

for tool in docker kind kubectl helm curl jq; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "ERROR: Missing required tool: $tool"
        exit 1
    fi

    echo "OK: $tool"
done

docker info >/dev/null

if [[ "$(helm version --template '{{.Version}}')" != v4.* ]]; then
    echo "ERROR: Helm 4 is required."
    exit 1
fi

echo
echo "[2/8] Preparing Kubernetes cluster..."

if kind get clusters | grep -qx "$CLUSTER"; then
    echo "Cluster already exists. Reusing it."
else
    kind create cluster \
        --name "$CLUSTER" \
        --config "$KIND_CONFIG"
fi

kubectl --context "$CONTEXT" wait \
    --for=condition=Ready node --all \
    --timeout=120s

echo
echo "[3/8] Building application images..."

docker build \
    --build-arg APP_VERSION="$APP_VERSION" \
    -t "todo-system/todo-service:$APP_VERSION" \
    services/todo-service

docker build \
    --build-arg APP_VERSION="$APP_VERSION" \
    -t "todo-system/activity-service:$APP_VERSION" \
    services/activity-service

docker build \
    --build-arg APP_VERSION=0.1.0 \
    -t todo-system/frontend:0.1.0 \
    services/frontend

echo
echo "[4/8] Loading application images into kind..."

kind load docker-image --name "$CLUSTER" \
    "todo-system/todo-service:$APP_VERSION"

kind load docker-image --name "$CLUSTER" \
    "todo-system/activity-service:$APP_VERSION"

kind load docker-image --name "$CLUSTER" \
    todo-system/frontend:0.1.0

echo
echo "[5/8] Preparing PostgreSQL and Core NATS images..."

TEMP_DIR=$(mktemp -d)

trap 'rm -rf "$TEMP_DIR"' EXIT

for image in postgres:17-alpine nats:2.11-alpine; do

    echo "Preparing $image..."

    docker pull --platform linux/amd64 "$image"

    docker image save \
        --platform linux/amd64 \
        -o "$TEMP_DIR/image.tar" "$image"

    kind load image-archive \
        "$TEMP_DIR/image.tar" \
        --name "$CLUSTER"

    rm -f "$TEMP_DIR/image.tar"

done

echo
echo "[6/8] Installing NATS JetStream..."

helm repo add nats \
    https://nats-io.github.io/k8s/helm/charts/ \
    --force-update

helm repo update

helm --kube-context "$CONTEXT" \
    upgrade --install nats nats/nats \
    --version "$NATS_CHART_VERSION" \
    --namespace messaging \
    --create-namespace \
    -f helm/jetstream/values.yaml \
    --wait --timeout 5m

kubectl --context "$CONTEXT" \
    -n messaging rollout status \
    deployment/nats-box \
    --timeout=120s

echo
echo "[7/8] Configuring stream and durable consumer..."

nats_cli() {
    kubectl --context "$CONTEXT" \
        -n messaging exec deployment/nats-box -- \
        nats --server nats://nats:4222 "$@"
}

nats_cli account info

if nats_cli stream info TODO_EVENTS >/dev/null 2>&1; then

    echo "Stream TODO_EVENTS already exists."

else

    nats_cli stream add TODO_EVENTS \
        --subjects "todo.>" \
        --storage file \
        --retention limits \
        --replicas 1 \
        --max-age 168h \
        --max-bytes 104857600 \
        --defaults

fi

if nats_cli consumer info \
    TODO_EVENTS ACTIVITY_SERVICE >/dev/null 2>&1; then

    echo "Consumer ACTIVITY_SERVICE already exists."

else

    nats_cli consumer add \
        TODO_EVENTS ACTIVITY_SERVICE \
        --pull \
        --filter "todo.>" \
        --ack explicit \
        --deliver all \
        --defaults

fi

echo
echo "[8/8] Validating configuration..."

helm lint --strict helm/todo-system \
    -f helm/environments/kind.yaml

helm lint --strict helm/todo-system \
    -f helm/environments/kind.yaml \
    -f helm/environments/jetstream.yaml

kubectl --context "$CONTEXT" get nodes

kubectl --context "$CONTEXT" -n messaging get pods

kubectl --context "$CONTEXT" -n messaging get pvc

nats_cli stream info TODO_EVENTS

nats_cli consumer info TODO_EVENTS ACTIVITY_SERVICE

echo
echo "========================================"
echo "  Setup completed successfully!"
echo "========================================"
echo
echo "Next steps:"
echo "  bash scripts/lab-jetstream/deploy-baseline.sh"
echo "  bash scripts/lab-jetstream/deploy-jetstream.sh"
echo "  bash scripts/lab-jetstream/demo.sh"
