# Event-Driven Order Engine

A high-throughput, event-driven e-commerce order processing backend built with Node.js, TypeScript, AWS SQS, and DynamoDB. 

The engine uses event choreography and optimistic concurrency control to guarantee inventory consistency, high availability, and horizontal scalability during peak order spikes.

---

## Architecture Overview

```
                      +-----------------------------+
                      |   Client / API Consumers    |
                      +--------------+--------------+
                                     |
                                POST /orders
                                     v
                      +-----------------------------+
                      |     Order Engine Service    |
                      |   (Express / TypeScript)    |
                      +-------+--------------+------+
                              |              |
      Conditional Put/Update  |              | Publish OrderCreated
                              v              v
            +--------------------+        +--------------------+
            |      DynamoDB      |        |      AWS SQS       |
            | (Orders/Inventory) |        | (order-events-q)   |
            +--------------------+        +----------+---------+
                                                     |
                                                     | Consume Event
                                                     v
                                          +--------------------+
                                          | Async Worker /     |
                                          | Saga Choreography  |
                                          +--------------------+
```

### Core Design Principles
- **Choreography-based Saga**: Decouples order placement from downstream fulfillment and notification pipelines via SQS.
- **Strict Concurrency Control**: Uses DynamoDB conditional expressions (`attribute_exists` / version checks) on the `Inventory` table to prevent oversell race conditions under concurrent load.
- **Strict Ingress Contracts**: Runtime schema validation via Zod isolates internal domain entities from client payloads, preventing pricing and status manipulation.
- **Isolated Local Environment**: Full local AWS emulation via LocalStack running in-memory with automated table and queue provisioning.

---

## Prerequisites

- **Node.js**: `>= 20.0.0` (LTS recommended)
- **Docker & Docker Compose**: For local AWS infrastructure emulation via LocalStack

---

## Getting Started

### 1. Install Dependencies
```bash
npm install
```

### 2. Start Local AWS Infrastructure
Spin up LocalStack (SQS + DynamoDB) with automated schema provisioning:
```bash
docker compose up -d
```

The startup hook automatically provisions:
- **SQS Queue**: `order-events-queue` (Visibility timeout: 30s, Retention: 24h)
- **DynamoDB Tables**:
  - `Orders` (Partition Key: `orderId` [String], Billing Mode: On-Demand)
  - `Inventory` (Partition Key: `productId` [String], Billing Mode: On-Demand)

Verify the provisioned resources:
```bash
# Query SQS queues
docker exec order_engine_localstack awslocal sqs list-queues

# Query DynamoDB tables
docker exec order_engine_localstack awslocal dynamodb list-tables
```

### 3. Build & Type Check
Compile TypeScript into strict production declarations and CommonJS bundles:
```bash
npm run build
```

---

## Project Structure

```
event-driven-order-engine/
├── docker-compose.yml          # LocalStack container configuration (SQS, DynamoDB)
├── package.json                # Project dependencies and build scripts
├── tsconfig.json               # Strict compiler configuration (ES2022)
├── scripts/
│   └── localstack-init.sh      # Idempotent AWS infrastructure bootstrap script
└── src/
    └── types/
        └── index.ts            # Domain models, Zod validation schemas, and SQS event envelopes
```

---

## Domain Contracts

- **`Order`**: Persisted order entity tracking lifecycle states (`PENDING`, `INVENTORY_RESERVED`, `INVENTORY_FAILED`, `PAID`, `COMPLETED`, `CANCELLED`).
- **`CreateOrderInput`**: Client request payload schema strictly decoupled from internal status and timestamps.
- **`Inventory`**: Stock management entity with optimistic locking support (`version`).
- **`OrderEvent`**: Standardized event envelope schema for SQS message exchange.
