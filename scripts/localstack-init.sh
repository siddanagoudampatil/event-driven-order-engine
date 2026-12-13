#!/usr/bin/env bash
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

create_queue_if_missing "order-events-queue"
create_table_if_missing "Orders" "orderId"
create_table_if_missing "Inventory" "productId"
create_outbox_table_if_missing
create_table_if_missing "IdempotencyKeys" "keyHash"
# TTL is cleanup only; the application treats expiresAtEpochSeconds as the logical deadline.
enable_ttl_if_disabled "IdempotencyKeys" "expiresAtEpochSeconds"

echo "=== LocalStack Resource Verification ==="
$AWS_CMD sqs list-queues || true
$AWS_CMD dynamodb list-tables || true
echo "=== LocalStack Initialization Completed ==="
