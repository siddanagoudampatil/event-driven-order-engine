#!/usr/bin/env bash
# Waits, with a deadline, until an isolated LocalStack container is ready for the integration tests:
#   1. the init hook (scripts/localstack-init.sh) finished with state SUCCESSFUL,
#   2. DynamoDB and SQS report running/available,
#   3. every table and queue named in .env.example exists (tables ACTIVE), and the Orders
#      ReconcileByDeadline index is ACTIVE.
# Usage: scripts/ci/wait-for-localstack.sh <container-name> <endpoint>   (TIMEOUT_SECONDS, default 180)
set -euo pipefail

container="${1:?container name required}"
endpoint="${2:?endpoint required, e.g. http://localhost:4577}"
timeout_seconds="${TIMEOUT_SECONDS:-180}"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
deadline=$((SECONDS + timeout_seconds))

# fail MESSAGE: prints why LocalStack is not ready and exits 1.
fail() { echo "LocalStack not ready: $*" >&2; exit 1; }

# Resource names come from the repository's documented configuration, not from this script.
# env_value NAME: the value of NAME in .env.example.
env_value() { grep -E "^$1=" "$repo_root/.env.example" | head -n1 | cut -d= -f2- | tr -d '[:space:]'; }
tables=()
while IFS= read -r t; do tables+=("$t"); done < <(grep -E '^[A-Z_]+_TABLE=' "$repo_root/.env.example" | cut -d= -f2- | tr -d ' \t\r')
queues=("$(env_value ORDER_EVENTS_QUEUE)" "$(env_value ORDER_EVENTS_DLQ)" "$(env_value ORDER_LIFECYCLE_QUEUE)")
[ "${#tables[@]}" -eq 6 ] || fail "expected 6 *_TABLE entries in .env.example, found ${#tables[@]}"
for q in "${queues[@]}"; do [ -n "$q" ] || fail "ORDER_EVENTS_QUEUE / ORDER_EVENTS_DLQ / ORDER_LIFECYCLE_QUEUE missing from .env.example"; done
echo "Expecting tables: ${tables[*]}; queues: ${queues[*]}"

# 1. Init hook. LocalStack reports each ready.d script as RUNNING, SUCCESSFUL or ERROR.
until init="$(curl -fsS --max-time 5 "$endpoint/_localstack/init/ready" 2>/dev/null)" \
  && grep -q '"completed": true' <<<"$init"; do
  if grep -q '"state": "ERROR"' <<<"${init:-}"; then fail "init hook failed: $init"; fi
  [ "$SECONDS" -lt "$deadline" ] || fail "init hook did not complete within ${timeout_seconds}s (last: ${init:-no answer})"
  sleep 2
done
grep -q '"name": "localstack-init.sh", "state": "SUCCESSFUL"' <<<"$init" \
  || fail "init hook did not report SUCCESSFUL: $init"
echo "Init hook: $init"

# 2. Services.
health="$(curl -fsS --max-time 5 "$endpoint/_localstack/health")"
for svc in dynamodb sqs; do
  grep -Eq "\"$svc\": \"(running|available)\"" <<<"$health" || fail "$svc is not running: $health"
done
echo "Services: dynamodb and sqs respond"

# 3. Resources, checked through the container's own CLI so the runner needs no AWS CLI.
# aws_in ARGS...: runs awslocal inside the container.
aws_in() { docker exec "$container" awslocal "$@"; }
for t in "${tables[@]}"; do
  status="$(aws_in dynamodb describe-table --table-name "$t" --query Table.TableStatus --output text)" \
    || fail "table $t is missing"
  [ "$status" = "ACTIVE" ] || fail "table $t is $status"
done
orders_table="$(env_value ORDERS_TABLE)"
index_status="$(aws_in dynamodb describe-table --table-name "$orders_table" \
  --query "Table.GlobalSecondaryIndexes[?IndexName=='ReconcileByDeadline'].IndexStatus | [0]" --output text)"
[ "$index_status" = "ACTIVE" ] || fail "index ReconcileByDeadline on $orders_table is $index_status"
for q in "${queues[@]}"; do
  aws_in sqs get-queue-url --queue-name "$q" --query QueueUrl --output text >/dev/null || fail "queue $q is missing"
done
echo "LocalStack ready after ${SECONDS}s: ${#tables[@]} tables ACTIVE, ReconcileByDeadline ACTIVE, ${#queues[@]} queues present"
