
#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

CLUSTER="${CLUSTER:-todo-lecture}"
CONTEXT="kind-$CLUSTER"
NAMESPACE="todo"
BASE_URL="${BASE_URL:-http://localhost:8080}"

EVENT_COUNT=5
RECOVERY_TIMEOUT=90

RUN_ID="$(date +%Y%m%d-%H%M%S)-$$"

EVIDENCE_DIR="../docs/evidence/demo-$RUN_ID"

mkdir -p "$EVIDENCE_DIR"

exec > >(tee "$EVIDENCE_DIR/demo-results.txt") 2>&1

MODE="baseline"
NEEDS_RECOVERY=0

echo "========================================"
echo "  NATS JetStream Reliability Demo"
echo "========================================"
echo "Run ID: $RUN_ID"
echo "Test events per mode: $EVENT_COUNT"

# Change replicas through Helm.
scale_activity() {

    local replicas="$1"

    local values=(
        -f helm/environments/kind.yaml
    )

    if [[ "$MODE" == "jetstream" ]]; then

        values+=(
            -f helm/environments/jetstream.yaml
        )

    else

        values+=(
            --set todoService.image.tag=0.3.0
            --set activityService.image.tag=0.3.0
        )

    fi

    helm --kube-context "$CONTEXT" \
        upgrade todo-system helm/todo-system \
        -n "$NAMESPACE" \
        "${values[@]}" \
        --set activityService.replicas="$replicas" \
        --wait --timeout 10m \
        --rollback-on-failure
}

# Restore the activity service if a test fails.
cleanup() {

    local exit_code=$?

    trap - EXIT

    if [[ "$NEEDS_RECOVERY" == "1" ]]; then

        echo "Restoring activity-service..."

        scale_activity 2 || \
            echo "WARNING: Automatic recovery failed."

    fi

    exit "$exit_code"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Wait until all activity pods have stopped.
wait_for_activity_shutdown() {

    for ((i=0; i<120; i++)); do

        local pods

        pods=$(kubectl --context "$CONTEXT" \
            -n "$NAMESPACE" get pods \
            -l app.kubernetes.io/name=activity-service \
            -o json | jq '.items | length')

        if [[ "$pods" == "0" ]]; then
            echo "Activity-service completely stopped."
            return 0
        fi

        sleep 2

    done

    echo "ERROR: Activity-service did not stop."
    return 1
}

# Check that the services have finished rolling out.
wait_for_services() {

    for service in todo-service activity-service; do

        kubectl --context "$CONTEXT" \
            -n "$NAMESPACE" rollout status \
            "deployment/todo-system-$service" \
            --timeout=300s

    done
}

# Create a task and verify that the API accepted it.
create_task() {

    local title="$1"

    curl --fail --silent --show-error \
        --max-time 15 \
        -X POST "$BASE_URL/api/todos" \
        -H "Content-Type: application/json" \
        -d "$(jq -nc --arg title "$title" \
            '{title: $title}')" |

        jq -e --arg title "$title" \
            'select(.title == $title)'

    echo "Created: $title"
}

# Count matching tasks or activities.
count_entries() {

    local endpoint="$1"
    local prefix="$2"

    curl --fail --silent --show-error \
        --max-time 10 \
        "$BASE_URL/api/$endpoint" |

        jq --arg prefix "$prefix" \
        '[.[] | select(
            (.title // "") | startswith($prefix)
        )] | length'
}

# Wait until the expected activity count is reached.
wait_for_activities() {

    local prefix="$1"
    local expected="$2"

    local deadline=$((SECONDS + RECOVERY_TIMEOUT))

    while ((SECONDS < deadline)); do

        local count

        if count=$(count_entries activity "$prefix"); then

            if [[ "$count" == "$expected" ]]; then
                return 0
            fi

        fi

        sleep 2

    done

    return 1
}

# Verify that normal message delivery works.
check_normal_operation() {

    local prefix="$1"

    echo "Checking normal message delivery..."

    create_task "$prefix-control"

    if ! wait_for_activities "$prefix" 1; then

        echo "ERROR: Control message was not delivered."
        return 1

    fi

    echo "Control message successfully delivered."
}

# Save API results for documentation.
save_evidence() {

    local name="$1"

    curl -fsS "$BASE_URL/api/todos" |

        jq . > "$EVIDENCE_DIR/$name-todos.json"

    curl -fsS "$BASE_URL/api/activity" |

        jq . > "$EVIDENCE_DIR/$name-activity.json"
}

# Access the JetStream broker.
nats_cli() {

    kubectl --context "$CONTEXT" \
        -n messaging exec deployment/nats-box -- \
        nats --server nats://nats:4222 "$@"
}


# TEST 1: Core NATS
echo
echo "========================================"
echo "  TEST 1: CORE NATS"
echo "========================================"

MODE="baseline"

bash scripts/lab-jetstream/deploy-baseline.sh

wait_for_services

check_normal_operation \
    "Demo-Control-Core-$RUN_ID"

BASELINE_PREFIX="Demo-Core-$RUN_ID"

echo
echo "Stopping activity-service..."

NEEDS_RECOVERY=1

scale_activity 0

wait_for_activity_shutdown

echo
echo "Creating tasks during outage..."

for ((i=1; i<=EVENT_COUNT; i++)); do

    create_task "$BASELINE_PREFIX-$i"

done

echo
echo "Restoring activity-service..."

scale_activity 2

wait_for_services

NEEDS_RECOVERY=0

# Verify that delivery works again after recovery.
check_normal_operation \
    "Demo-Recovered-Core-$RUN_ID"

# Observation period for potentially delayed events.
sleep 15

BASELINE_TASKS=$(count_entries \
    todos "$BASELINE_PREFIX")

BASELINE_RECEIVED=$(count_entries \
    activity "$BASELINE_PREFIX")

BASELINE_LOST=$((BASELINE_TASKS - BASELINE_RECEIVED))

save_evidence "baseline"

echo
echo "Core NATS results:"
echo "Tasks created: $BASELINE_TASKS"
echo "Activities received: $BASELINE_RECEIVED"
echo "Missing events: $BASELINE_LOST"

# TEST 2: JetStream
echo
echo "========================================"
echo "  TEST 2: NATS JETSTREAM"
echo "========================================"

MODE="jetstream"

bash scripts/lab-jetstream/deploy-jetstream.sh

wait_for_services

check_normal_operation \
    "Demo-Control-JetStream-$RUN_ID"

JETSTREAM_PREFIX="Demo-JetStream-$RUN_ID"

echo
echo "Stopping activity-service..."

NEEDS_RECOVERY=1

scale_activity 0

wait_for_activity_shutdown

echo
echo "Creating tasks during outage..."

for ((i=1; i<=EVENT_COUNT; i++)); do

    create_task "$JETSTREAM_PREFIX-$i"

done

echo
echo "Checking stored messages during outage..."

nats_cli stream info TODO_EVENTS |

    tee "$EVIDENCE_DIR/jetstream-outage-stream.txt"

nats_cli consumer info \
    TODO_EVENTS ACTIVITY_SERVICE |

    tee "$EVIDENCE_DIR/jetstream-outage-consumer.txt"

echo
echo "Restoring activity-service..."

scale_activity 2

wait_for_services

NEEDS_RECOVERY=0

echo
echo "Waiting for stored events to be processed..."

if wait_for_activities \
    "$JETSTREAM_PREFIX" "$EVENT_COUNT"; then

    echo "All test activities received."

else

    echo "WARNING: Expected activity count not reached."

fi

JETSTREAM_TASKS=$(count_entries \
    todos "$JETSTREAM_PREFIX")

JETSTREAM_RECEIVED=$(count_entries \
    activity "$JETSTREAM_PREFIX")

JETSTREAM_LOST=$((JETSTREAM_TASKS - JETSTREAM_RECEIVED))

save_evidence "jetstream"

nats_cli consumer info \
    TODO_EVENTS ACTIVITY_SERVICE |

    tee "$EVIDENCE_DIR/jetstream-recovered-consumer.txt"

# FINAL COMPARISON
if [[ "$BASELINE_TASKS" != "$EVENT_COUNT" ||
      "$JETSTREAM_TASKS" != "$EVENT_COUNT" ]]; then

    echo "ERROR: Unexpected number of test tasks."
    exit 1

fi

BASELINE_RATE=$((100 * BASELINE_RECEIVED / BASELINE_TASKS))

JETSTREAM_RATE=$((100 * JETSTREAM_RECEIVED / JETSTREAM_TASKS))

IMPROVEMENT=$((JETSTREAM_RATE - BASELINE_RATE))

echo
echo "========================================"
echo "  FINAL BEFORE / AFTER COMPARISON"
echo "========================================"
echo

printf "%-23s %12s %12s\n" \
    "Metric" "Core NATS" "JetStream"

printf "%-23s %12s %12s\n" \
    "Created tasks" "$BASELINE_TASKS" "$JETSTREAM_TASKS"

printf "%-23s %12s %12s\n" \
    "Received activities" "$BASELINE_RECEIVED" \
    "$JETSTREAM_RECEIVED"

printf "%-23s %12s %12s\n" \
    "Missing events" "$BASELINE_LOST" "$JETSTREAM_LOST"

printf "%-23s %12s %12s\n" \
    "Delivery rate" "$BASELINE_RATE%" "$JETSTREAM_RATE%"

echo
echo "Improvement: $IMPROVEMENT percentage points"
echo

if [[ "$BASELINE_RECEIVED" == "0" &&
      "$JETSTREAM_RECEIVED" == "$EVENT_COUNT" ]]; then

    echo "RESULT: PASS"

    echo "JetStream successfully preserved all test events"
    echo "during the activity-service outage."

else

    echo "RESULT: FAIL"
    echo "Unexpected before/after comparison."

    exit 1

fi

echo
echo "Evidence saved to:"
echo "$EVIDENCE_DIR"

echo
echo "Demo completed successfully!"
echo "The system remains in JetStream mode."
