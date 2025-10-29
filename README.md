# CQRS + CDC Demo — Readme

> **Project:** CQRS (Command Query Responsibility Segregation) with CDC (Change Data Capture) using Node.js, MongoDB Change Streams and Kafka
>
> **Purpose:** A small, educational example that demonstrates how to separate write and read models, capture changes from the write model using MongoDB Change Streams (CDC), publish them to Kafka, and update a read model that powers query endpoints.

---

## Table of Contents

1. [Summary & Goals](#summary--goals)
2. [Architecture Overview](#architecture-overview)
3. [Components and Responsibilities](#components-and-responsibilities)
4. [Event Shape & Conventions](#event-shape--conventions)
5. [Environment & Prerequisites](#environment--prerequisites)
6. [Folder Structure](#folder-structure)
7. [Running Locally (Step-by-step)](#running-locally-step-by-step)
8. [Testing & Postman / cURL Examples](#testing--postman--curl-examples)
9. [Operational Concerns](#operational-concerns)
10. [Failure Modes & Recovery](#failure-modes--recovery)
11. [Scaling & Performance](#scaling--performance)
12. [Security Considerations](#security-considerations)
13. [Schema Evolution & Compatibility](#schema-evolution--compatibility)
14. [Monitoring & Observability](#monitoring--observability)
15. [Production Considerations & Deployment](#production-considerations--deployment)
16. [Appendix: Useful Commands & Tips](#appendix-useful-commands--tips)

---

## Summary & Goals

This repository demonstrates a pattern often used in modern distributed systems where the _write_ side (commands) and _read_ side (queries) are separated (CQRS), and changes to the write-side database are captured and propagated via an event bus (CDC → Kafka) to keep the read model up to date.

Goals:

- Show how to capture DB changes using **MongoDB Change Streams**.
- Publish CDC events to **Kafka**.
- Consume Kafka events in a read service and keep a separate **read_db** in sync.
- Provide simple REST APIs for write and read sides to validate eventual consistency.
- Provide an educational, production-aware README describing operational considerations.

---

## Architecture Overview

```
Client --> Write Service (REST) --> write_db (MongoDB)
                         |
                      CDC Worker (Mongo Change Stream)
                         |
                      Kafka Topic (users.changed)
                         |
                   Read Service (Kafka Consumer)
                         |
                      read_db (MongoDB)
                         |
                 Client --> Read Service (REST)
```

- The **write service** accepts commands (create/update/delete), persists to `write_db`, and may optionally produce events itself.
- The **CDC worker** watches `write_db.users` change stream and publishes normalized events to Kafka.
- The **read service** consumes events from Kafka and updates `read_db` (the query model).
- Clients query the read service for fast, query-optimized responses.

This results in **eventual consistency** between the write model and the read model.

---

## Components and Responsibilities

### 1. Write Service

- Exposes endpoints like `POST /users` (and optionally `PUT /users/:id`, `DELETE /users/:id`).
- Persists to `write_db.users` (primary truth for writes).
- Minimal validation and authorization logic.
- Returns created/updated resource ID and status immediately.

### 2. CDC Worker

- Uses `collection.watch()` with `{ fullDocument: 'updateLookup' }` to capture changes.
- Normalizes MongoDB change events into lightweight CDC events with the shape `{ op, entity, data, ts }`.
- Publishes events to a Kafka topic (e.g., `users.changed`).
- Logs publishing success/failure and implements transient error handling.

### 3. Read Service

- Kafka consumer subscribed to `users.changed`.
- Applies events to `read_db.users` using `updateOne({ id }, { $set: ... }, { upsert: true })` for `create`/`update` and `deleteOne` for `delete`.
- Exposes `GET /users` and `GET /users/:id` for clients.

### 4. Kafka

- Acts as the central event bus.
- Allows multiple consumers (read model(s), audit services, analytics) to subscribe independently.

---

## Event Shape & Conventions

- Standardized event structure simplifies consumers and future integrations.

Example event (create):

```json
{
  "op": "create",
  "entity": "user",
  "data": {
    "_id": "ObjectId(...)",
    "id": "uuid-v4",
    "name": "Alice",
    "email": "alice@example.com",
    "createdAt": "2025-10-29T...Z"
  },
  "ts": "2025-10-29T...Z"
}
```

- `op` — One of `create`, `update`, `replace`, `delete` (consider mapping `replace` to `update` in consumers if desired).
- `entity` — e.g., `user`, `order`.
- `data` — full document (`fullDocument`) for insert/replace/updateLookup; for `delete` typically `documentKey`.
- `ts` — event production timestamp.

**Notes:**

- Keep events concise but include necessary metadata (source DB `_id`, domain `id`, correlation ids, causation ids, etc.).
- Consider adding `correlationId` and `traceId` for distributed tracing.

---

## Environment & Prerequisites

- Node.js >= 16 (or current LTS)
- npm or yarn
- Docker & Docker Compose (optional but recommended for local multi-service testing)
- Running Kafka broker(s) and Zookeeper (or a single-node dev image)
- Two MongoDB instances (or two logical DBs) for `write_db` and `read_db`

Environment variables used by services (example):

**Write service `.env`**

```
PORT=3001
MONGO_URI=mongodb://localhost:27018
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC=users.changed
```

**CDC worker `.env`**

```
MONGO_URI=mongodb://localhost:27018
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC=users.changed
```

**Read service `.env`**

```
PORT=3002
MONGO_URI=mongodb://localhost:27019
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC=users.changed
```

---

## Folder Structure

```
root/
├── write-service/
│   ├── server.js
│   ├── mongo.js
│   ├── kafkaProducer.js (optional)
│   └── .env
├── cdc-worker/
│   ├── server.js (or index.js)
│   ├── mongo.js
│   ├── kafkaProducer.js
│   └── .env
├── read-service/
│   ├── server.js
│   ├── consumer.js
│   ├── mongo.js
│   └── .env
├── docker-compose.yml
└── README.md
```

---

## Running Locally (Step-by-step)

### 1. Start infra using Docker Compose (recommended)

Example `docker-compose.yml` (development):

```yaml
version: "3.8"
services:
  zookeeper:
    image: bitnami/zookeeper:latest
    environment:
      - ALLOW_ANONYMOUS_LOGIN=yes
    ports:
      - "2181:2181"

  kafka:
    image: bitnami/kafka:latest
    depends_on:
      - zookeeper
    environment:
      - KAFKA_CFG_ZOOKEEPER_CONNECT=zookeeper:2181
      - ALLOW_PLAINTEXT_LISTENER=yes
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092
    ports:
      - "9092:9092"

  mongo-write:
    image: mongo:6
    ports:
      - "27018:27017"
    volumes:
      - mongo-write-data:/data/db

  mongo-read:
    image: mongo:6
    ports:
      - "27019:27017"
    volumes:
      - mongo-read-data:/data/db

volumes:
  mongo-write-data:
  mongo-read-data:
```

Bring up infra:

```bash
docker-compose up -d
```

### 2. Start services

Open three terminals and start each service (example using node directly):

**Write service**

```bash
cd write-service
npm install
node server.js
```

**CDC worker**

```bash
cd cdc-worker
npm install
node server.js
```

**Read service**

```bash
cd read-service
npm install
node server.js
```

You should see logs that indicate successful connections and subscriptions.

---

## Testing & Postman / cURL Examples

### Create a user (write side)

**POST** `http://localhost:3001/users`

Request body:

```json
{ "name": "Alice", "email": "alice@example.com" }
```

Expected write-service response: 201 Created with the user object and an `id`.

### Observe CDC & Kafka

- CDC worker logs will show a published event: `CDC worker: published event create <id>`
- Read service logs will show: `consumed event create user <id>`

### Validate read model

**GET** `http://localhost:3002/users`

- The user should appear here after a short delay (eventual consistency).

**GET** `http://localhost:3002/users/:id`

- Should return the single user.

### cURL examples

Create:

```bash
curl -X POST http://localhost:3001/users \
  -H "Content-Type: application/json" \
  -d '{"name":"Alice","email":"alice@example.com"}'
```

Read all:

```bash
curl http://localhost:3002/users
```

Read one:

```bash
curl http://localhost:3002/users/<id>
```

---

## Operational Concerns

### Delivery Semantics

- **MongoDB Change Streams** + **Kafka** typically yield **at-least-once** delivery — consumers must be idempotent.
- Use `upsert` and `id`-based writes so repeated events don't create duplicates.

### Ordering

- Kafka provides ordering **per partition**. Choose partitioning key carefully (e.g., `user.id`) if ordering per entity matters.
- Single partition guarantees global ordering but limits throughput.

### Idempotency

- Include a unique domain `id` (UUID) in your documents and events.
- Consumers should `upsert` based on `id`, not on Mongo `_id` which may vary across DBs.

### Backpressure & Throughput

- If consumers lag, consider increasing consumer instances (same group) or scale partitions.
- Monitor consumer lag with tools (Kafka Manager, Burrow, Confluent Control Center).

### Schema & Validation

- Enforce schema at the write-service level.
- In production, consider using **Avro** or **JSON Schema** in Kafka for strong, versioned schemas.

---

## Failure Modes & Recovery

### CDC worker fails / restarts

- Change Streams resume from the last seen resume token. Ensure the `oplog`/`change stream` window is large enough or have a fallback.
- If the stream gap is too large, you may need to re-scan the collection and publish a snapshot of current state.

### Kafka unavailable when publishing

- Implement retry with exponential backoff.
- Persist events to a local retry queue or durable store if outages are long.

### Consumer fails to apply events

- Consumers should log failures and optionally push failed events to a DLQ (Dead Letter Queue) topic for manual inspection.

### Divergence between write & read DB

- Provide an admin reconciliation job that scans `write_db.users` and repairs `read_db.users` by publishing compensation events or directly syncing documents.

---

## Scaling & Performance

- **Kafka partitions** are the primary way to scale event throughput; increase partitions and spread keys.
- **Multiple read replicas** (multiple instances of read-service in same consumer group) can process partitions in parallel.
- Consider **materialized views** or precomputed aggregations in the read model for heavy queries.

---

## Security Considerations

- **Authentication & Authorization** on write endpoints — validate who can write.
- **Network security** — restrict MongoDB and Kafka access to trusted networks.
- **Encrypt** data-in-transit: enable TLS for Kafka and MongoDB in production.
- **Audit logs** — consider publishing audit events or enriching events with `userId`, `actor`, `ip`, `traceId`.

---

## Schema Evolution & Compatibility

- Follow backward-compatible changes for consumers (non-breaking additions only).
- Use schema registries (Avro/Protobuf) and versioning for production systems.
- Consumers should ignore unknown fields unless strictly necessary.

---

## Monitoring & Observability

- Instrument services with metrics (Prometheus): request rates, success/failure counts, Kafka produce/consume rates, consumer lag, change stream errors.
- Centralized logs (ELK / Loki) for correlating events across services.
- Distributed tracing (Jaeger / OpenTelemetry) to trace through write → CDC → read pipelines using correlation/trace ids.

---

## Production Considerations & Deployment

- Run Kafka as a cluster (3+ brokers) with durable storage.
- Use managed Kafka (Confluent Cloud, AWS MSK) if you prefer not to manage infra.
- Use replica sets for MongoDB and enable proper replica set read/write concerns.
- Harden restart and retry logic for CDC worker and consumers.
- Use Kubernetes for orchestration; ensure you set resource requests/limits and liveness/readiness probes.

---

## Appendix: Useful Commands & Tips

- View Kafka topic:

```bash
# list topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# describe topic
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic users.changed
```

- MongoDB shell quick checks:

```js
use write_db
db.users.find().pretty()

use read_db
db.users.find().pretty()
```

- Reconciliation script idea: iterate write_db.users and ensure read_db.users `upsert` mirror.

---

## Final Notes

This demo is intentionally simple to make the CDC and CQRS interactions explicit and easy to reason about. Real-world systems require careful attention to durability, security, monitoring, schema governance, and operational runbooks. Use this repository as a starting point; extend it with schema management, retry/compaction strategies, DLQs, tracing and production-grade deployment patterns.
