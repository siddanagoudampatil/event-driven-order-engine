#!/usr/bin/env bash
# LocalStack init hook: creates the queues, tables and indexes the engine needs. Idempotent, so it also upgrades an existing environment in place.

set -euo pipefail

AWS_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
LOCALSTACK_ENDPOINT="${LOCALSTACK_ENDPOINT:-http://localhost:4566}"

# Architectural Note: Use awslocal if running inside LocalStack container,
# otherwise fallback to aws CLI with explicit endpoint configuration.
if command -v awslocal >/dev/null 2>&1; then
  AWS_CMD="awslocal"
else
  AWS_CMD="aws --endpoint-url=${LOCALSTACK_ENDPOINT} --region=${AWS_REGION}"
fi

echo "=== Initializing LocalStack AWS Resources (${AWS_REGION}) ==="

# create_queue_if_missing NAME: creates the SQS queue unless it already exists.
create_queue_if_missing() {
  local queue_name="$1"
  if $AWS_CMD sqs get-queue-url --queue-name "$queue_name" >/dev/null 2>&1; then
    echo "SQS Queue '${queue_name}' already exists. Skipping."
  else
    echo "Creating SQS Queue: ${queue_name}..."
    $AWS_CMD sqs create-queue \
      --queue-name "$queue_name" \
      --attributes VisibilityTimeout=30,MessageRetentionPeriod=86400
  fi
}

# Main queue with a dead-letter queue. Attributes are (re)applied when the queue already exists,
# so an environment created before the DLQ existed is upgraded in place.
configure_event_queues() {
  local dlq_name="order-events-dlq"
  local queue_name="order-events-queue"
  create_queue_if_missing "$dlq_name"
  local dlq_url dlq_arn
  dlq_url=$($AWS_CMD sqs get-queue-url --queue-name "$dlq_name" --query QueueUrl --output text)
  dlq_arn=$($AWS_CMD sqs get-queue-attributes --queue-url "$dlq_url" \
    --attribute-names QueueArn --query Attributes.QueueArn --output text)
  # Retain dead letters longer than the main queue keeps messages.
  $AWS_CMD sqs set-queue-attributes --queue-url "$dlq_url" --attributes MessageRetentionPeriod=1209600
  create_queue_if_missing "$queue_name"
  local queue_url
  queue_url=$($AWS_CMD sqs get-queue-url --queue-name "$queue_name" --query QueueUrl --output text)
  echo "Applying RedrivePolicy (maxReceiveCount=5 -> ${dlq_name}) and VisibilityTimeout=30 to ${queue_name}..."
  local attrs
  attrs=$(printf '{"VisibilityTimeout":"30","RedrivePolicy":"{\\"deadLetterTargetArn\\":\\"%s\\",\\"maxReceiveCount\\":\\"5\\"}"}' "$dlq_arn")
  $AWS_CMD sqs set-queue-attributes --queue-url "$queue_url" --attributes "$attrs"
}

# create_table_if_missing NAME KEY: creates an on-demand table with a string partition key KEY unless it exists.
create_table_if_missing() {
  local table_name="$1"
  local key_attr="$2"
  if $AWS_CMD dynamodb describe-table --table-name "$table_name" >/dev/null 2>&1; then
    echo "DynamoDB Table '${table_name}' already exists. Skipping."
  else
    echo "Creating DynamoDB Table: ${table_name}..."
    $AWS_CMD dynamodb create-table \
      --table-name "$table_name" \
      --attribute-definitions AttributeName="${key_attr}",AttributeType=S \
      --key-schema AttributeName="${key_attr}",KeyType=HASH \
      --billing-mode PAY_PER_REQUEST
  fi
}

# create_outbox_table_if_missing: creates the Outbox table with its PendingByShard index unless it exists.
create_outbox_table_if_missing() {
  local table_name="Outbox"
  if $AWS_CMD dynamodb describe-table --table-name "$table_name" >/dev/null 2>&1; then
    echo "DynamoDB Table '${table_name}' already exists. Skipping."
  else
    # Sparse GSI: only records that still carry pendingShard (unpublished events) are indexed.
    echo "Creating DynamoDB Table: ${table_name} (GSI PendingByShard)..."
    $AWS_CMD dynamodb create-table \
      --table-name "$table_name" \
      --attribute-definitions \
        AttributeName=eventId,AttributeType=S \
        AttributeName=pendingShard,AttributeType=S \
        AttributeName=occurredAt,AttributeType=S \
      --key-schema AttributeName=eventId,KeyType=HASH \
      --global-secondary-indexes \
        '[{"IndexName":"PendingByShard","KeySchema":[{"AttributeName":"pendingShard","KeyType":"HASH"},{"AttributeName":"occurredAt","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]' \
      --billing-mode PAY_PER_REQUEST
  fi
}

# Sparse GSI on Orders: only live orders (INVENTORY_RESERVED, PAYMENT_PENDING) carry reconcileShard and
# reconcileAt. Added with UpdateTable when missing, so an Orders table created before milestone 3 is
# upgraded in place (DynamoDB backfills the index from existing items); a second run changes nothing.
ensure_orders_reconcile_index() {
  local table_name="Orders"
  local index_name="ReconcileByDeadline"
  local present
  present=$($AWS_CMD dynamodb describe-table --table-name "$table_name" \
    --query "length(Table.GlobalSecondaryIndexes[?IndexName=='${index_name}'] || \`[]\`)" --output text)
  if [ "$present" != "0" ]; then
    echo "GSI '${index_name}' on '${table_name}' already exists. Skipping."
  else
    echo "Adding GSI ${index_name} to ${table_name}..."
    $AWS_CMD dynamodb update-table --table-name "$table_name" \
      --attribute-definitions AttributeName=reconcileShard,AttributeType=S AttributeName=reconcileAt,AttributeType=S \
      --global-secondary-index-updates \
        '[{"Create":{"IndexName":"ReconcileByDeadline","KeySchema":[{"AttributeName":"reconcileShard","KeyType":"HASH"},{"AttributeName":"reconcileAt","KeyType":"RANGE"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}}]' \
      >/dev/null
  fi
  local status=""
  for _ in $(seq 1 60); do
    status=$($AWS_CMD dynamodb describe-table --table-name "$table_name" \
      --query "Table.GlobalSecondaryIndexes[?IndexName=='${index_name}'].IndexStatus | [0]" --output text)
    [ "$status" = "ACTIVE" ] && break
    sleep 1
  done
  [ "$status" = "ACTIVE" ] || { echo "GSI ${index_name} is ${status}, not ACTIVE" >&2; exit 1; }
  echo "GSI ${index_name} on ${table_name} is ACTIVE."
}

# enable_ttl_if_disabled TABLE ATTR: turns on DynamoDB TTL for TABLE on ATTR unless it is already on.
enable_ttl_if_disabled() {
  local table_name="$1"
  local attr="$2"
  local status
  status=$($AWS_CMD dynamodb describe-time-to-live --table-name "$table_name" \
    --query 'TimeToLiveDescription.TimeToLiveStatus' --output text 2>/dev/null || echo "UNKNOWN")
  if [ "$status" = "ENABLED" ] || [ "$status" = "ENABLING" ]; then
    echo "TTL on '${table_name}' already ${status}. Skipping."
  else
    echo "Enabling TTL on ${table_name}.${attr}..."
    $AWS_CMD dynamodb update-time-to-live --table-name "$table_name" \
      --time-to-live-specification "Enabled=true,AttributeName=${attr}"
  fi
}

configure_event_queues
# ORDER_CANCELLED events. No consumer yet; the payment worker never reads this queue.
create_queue_if_missing "order-lifecycle-events"
create_table_if_missing "Orders" "orderId"
ensure_orders_reconcile_index
create_table_if_missing "Inventory" "productId"
create_outbox_table_if_missing
create_table_if_missing "IdempotencyKeys" "keyHash"
# TTL is cleanup only; the application treats expiresAtEpochSeconds as the logical deadline.
enable_ttl_if_disabled "IdempotencyKeys" "expiresAtEpochSeconds"
# One item per consumed event: the worker's idempotency record (attribute_not_exists(eventId)).
create_table_if_missing "ProcessedEvents" "eventId"
# The simulated payment provider's own record of attempts, shared by the worker and the reconciler.
create_table_if_missing "PaymentAttempts" "idempotencyKey"

echo "=== LocalStack Resource Verification ==="
$AWS_CMD sqs list-queues || true
$AWS_CMD dynamodb list-tables || true
echo "=== LocalStack Initialization Completed ==="
