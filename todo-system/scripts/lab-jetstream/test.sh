
#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

CLUSTER="${CLUSTER:-todo-lecture}"
CONTEXT="kind-$CLUSTER"
BASE_URL="${BASE_URL:-http://localhost:8080}"

RUN_ID="$(date +%Y%m%d-%H%M%S)-$$"
EVIDENCE_DIR="../docs/evidence/tests-$RUN_ID"

mkdir -p "$EVIDENCE_DIR"

exec > >(tee "$EVIDENCE_DIR/test-results.txt") 2>&1

NEEDS_RECOVERY=0

echo "========================================"
echo "  JetStream Reliability Tests"
echo "========================================"

nats_cli() {
    kubectl --context "$CONTEXT" \
        -n messaging exec deployment/nats-box -- \
        nats --server nats://nats:4222 "$@"
}

scale_activity() {
    helm --kube-context "$CONTEXT" \
        upgrade todo-system helm/todo-system \
        -n todo \
        -f helm/environments/kind.yaml \
        -f helm/environments/jetstream.yaml \
        --set activityService.replicas="$1" \
        --wait --timeout 10m \
        --rollback-on-failure
}

cleanup() {
    local exit_code=$?
    trap - EXIT

    if [[ "$NEEDS_RECOVERY" == "1" ]]; then
        echo "Restoring activity-service..."
        scale_activity 2 || \
            echo "WARNING: Recovery failed."
    fi

    exit "$exit_code"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

create_task() {
    curl -fsS --max-time 15 \
        -X POST "$BASE_URL/api/todos" \
        -H "Content-Type: application/json" \
        -d "$(jq -nc --arg title "$1" \
            '{title: $title}')"
}

count_activities() {
    curl -fsS --max-time 10 \
        "$BASE_URL/api/activity" |
        jq --arg title "$1" \
        '[.[] | select(
            .title == $title and
            .type == "todo.created"
        )] | length'
}

wait_for_activity() {
    local title="$1"

    for ((i=0; i<45; i++)); do
        if [[ "$(count_activities "$title")" == "1" ]]; then
            return 0
        fi

        sleep 2
    done

    return 1
}

wait_for_ack() {
    local sequence="$1"

    for ((i=0; i<45; i++)); do
        if nats_cli consumer info \
            TODO_EVENTS ACTIVITY_SERVICE --json |
            jq -e --argjson seq "$sequence" \
            '.ack_floor.stream_seq >= $seq' \
            >/dev/null; then
            return 0
        fi

        sleep 2
    done

    return 1
}

echo
echo "Deploying JetStream mode..."

bash scripts/lab-jetstream/deploy-jetstream.sh

# T04: Duplicate event handling
echo
echo "========================================"
echo "  T04: Duplicate Event Handling"
echo "========================================"

TITLE="Test-Duplicate-$RUN_ID"

create_task "$TITLE" |
    tee "$EVIDENCE_DIR/duplicate-task.json"

wait_for_activity "$TITLE"

echo "Original event successfully processed."

SEQUENCE=$(nats_cli stream info TODO_EVENTS --json |
    jq -er '.state.last_seq')

echo "Original stream sequence: $SEQUENCE"

# Retrieve the stored event without consuming it.
nats_cli request --raw \
    '$JS.API.STREAM.MSG.GET.TODO_EVENTS' \
    "{\"seq\":$SEQUENCE}" \
    > "$EVIDENCE_DIR/original-message.json"

PAYLOAD=$(jq -er '.message.data | @base64d' \
    "$EVIDENCE_DIR/original-message.json")

SUBJECT=$(jq -er '.message.subject' \
    "$EVIDENCE_DIR/original-message.json")

# Confirm that we retrieved the correct test event.
echo "$PAYLOAD" |
    jq -e --arg title "$TITLE" \
    '.data.title == $title' >/dev/null

echo "$PAYLOAD" |
    jq . > "$EVIDENCE_DIR/duplicate-event.json"

echo "Publishing the same event again..."

# Publish the same payload and CloudEvent ID.
# No Nats-Msg-Id header is supplied, so the
# application must handle the duplicate.
nats_cli request --raw "$SUBJECT" "$PAYLOAD" |
    tee "$EVIDENCE_DIR/duplicate-publish-ack.json"

DUPLICATE_SEQUENCE=$(jq -er '.seq' \
    "$EVIDENCE_DIR/duplicate-publish-ack.json")

[[ "$DUPLICATE_SEQUENCE" -gt "$SEQUENCE" ]]

wait_for_ack "$DUPLICATE_SEQUENCE"

DUPLICATE_COUNT=$(count_activities "$TITLE")

echo "Expected activity records: 1"
echo "Actual activity records: $DUPLICATE_COUNT"

if [[ "$DUPLICATE_COUNT" != "1" ]]; then
    echo "T04: FAIL"
    exit 1
fi

echo "T04: PASS"

# T05: Broker persistence
echo
echo "========================================"
echo "  T05: Broker Persistence"
echo "========================================"

TITLE="Test-Persistence-$RUN_ID"

echo "Stopping activity-service..."

NEEDS_RECOVERY=1

scale_activity 0

for ((i=0; i<120; i++)); do

    PODS=$(kubectl --context "$CONTEXT" \
        -n todo get pods \
        -l app.kubernetes.io/name=activity-service \
        -o json | jq '.items | length')

    if [[ "$PODS" == "0" ]]; then
        break
    fi

    sleep 2
done

if [[ "$PODS" != "0" ]]; then
    echo "ERROR: Activity-service is still running."
    exit 1
fi

echo "Creating a task while consumer is offline..."

create_task "$TITLE" |
    tee "$EVIDENCE_DIR/persistence-task.json"

nats_cli stream info TODO_EVENTS --json \
    > "$EVIDENCE_DIR/stream-before-restart.json"

nats_cli consumer info \
    TODO_EVENTS ACTIVITY_SERVICE --json \
    > "$EVIDENCE_DIR/consumer-before-restart.json"

BEFORE=$(jq -er '.state.messages' \
    "$EVIDENCE_DIR/stream-before-restart.json")

LAST_SEQUENCE=$(jq -er '.state.last_seq' \
    "$EVIDENCE_DIR/stream-before-restart.json")

PENDING=$(jq -er '.num_pending' \
    "$EVIDENCE_DIR/consumer-before-restart.json")

echo "Stored messages before restart: $BEFORE"
echo "Pending messages: $PENDING"

if [[ "$PENDING" != "1" ]]; then
    echo "ERROR: Expected exactly one pending event."
    exit 1
fi

echo "Restarting NATS broker pod..."

kubectl --context "$CONTEXT" \
    -n messaging delete pod nats-0 \
    --wait=true

kubectl --context "$CONTEXT" \
    -n messaging rollout status \
    statefulset/nats \
    --timeout=300s

echo "Checking JetStream availability..."

READY=0

for ((i=0; i<60; i++)); do
    if nats_cli account info >/dev/null 2>&1; then
        READY=1
        break
    fi

    sleep 2
done

if [[ "$READY" != "1" ]]; then
    echo "ERROR: NATS did not recover."
    exit 1
fi

nats_cli stream info TODO_EVENTS --json \
    > "$EVIDENCE_DIR/stream-after-restart.json"

nats_cli consumer info \
    TODO_EVENTS ACTIVITY_SERVICE --json \
    > "$EVIDENCE_DIR/consumer-after-restart.json"

AFTER=$(jq -er '.state.messages' \
    "$EVIDENCE_DIR/stream-after-restart.json")

PENDING_AFTER=$(jq -er '.num_pending' \
    "$EVIDENCE_DIR/consumer-after-restart.json")

echo "Stored messages after restart: $AFTER"
echo "Pending messages after restart: $PENDING_AFTER"

if [[ "$BEFORE" != "$AFTER" ||
      "$PENDING_AFTER" != "1" ]]; then

    echo "T05: FAIL - Message state changed."
    exit 1
fi

echo "Restoring activity-service..."

scale_activity 2

NEEDS_RECOVERY=0

wait_for_activity "$TITLE"
wait_for_ack "$LAST_SEQUENCE"

PERSISTENCE_COUNT=$(count_activities "$TITLE")

echo "Recovered activity records: $PERSISTENCE_COUNT"

if [[ "$PERSISTENCE_COUNT" != "1" ]]; then
    echo "T05: FAIL"
    exit 1
fi

nats_cli consumer info \
    TODO_EVENTS ACTIVITY_SERVICE \
    > "$EVIDENCE_DIR/consumer-final.txt"

echo "T05: PASS"

# Final results
echo
echo "========================================"
echo "  FINAL TEST RESULTS"
echo "========================================"
echo "T04 - Duplicate Event Handling: PASS"
echo "T05 - Broker Persistence:       PASS"
echo
echo "Overall result: PASS"
echo "Evidence saved to: $EVIDENCE_DIR"
echo "All reliability tests completed."
