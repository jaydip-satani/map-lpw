# Simple CQRS + CDC demo (Node.js, Kafka, MongoDB)

This repository demonstrates a tiny microservice system with separated write and read responsibilities (CQRS) and asynchronous propagation via Kafka (CDC-like events emitted by the write service).

Components

- docker-compose: runs Zookeeper, Kafka, MongoDB
- write-service: Express API to create/update/delete domain objects (write model). After writes it emits events to Kafka.
- read-service: Kafka consumer that applies events to a read-model collection and exposes read REST endpoints.

Quick start (Windows PowerShell)

1. Start infrastructure with Docker Compose

```powershell
cd c:\Users\admin\Desktop\tempmap
docker-compose up -d
```

2. Start services (from host machine or inside containers). For local dev you can run both services with Node.js installed:

Open two terminals and run:

```powershell
# Terminal 1 - write service
cd c:\Users\admin\Desktop\tempmap\write-service
npm install
npm start

# Terminal 2 - read service
cd c:\Users\admin\Desktop\tempmap\read-service
npm install
npm start
```

3. Example requests

Create a user (write service will insert into write DB and publish Kafka event):

```powershell
curl -X POST http://localhost:3001/users -H "Content-Type: application/json" -d '{"name":"Alice","email":"alice@example.com"}'
```

Read the user (from read model; give the consumer a second to process the Kafka event):

```powershell
curl http://localhost:3002/users
curl http://localhost:3002/users/<id>
```

Notes

- The write service emits events to Kafka; the read service consumes them and maintains a separate read-model collection. This models CDC propagation at the application level.
- In production you may prefer a DB-level CDC solution (Debezium) to emit events when the DB changes. This demo keeps things simple and self-contained.

Environment defaults

- MongoDB: mongodb://localhost:27017 (or use the Docker Compose mongo host when services run in containers: mongodb://mongo:27017)
- Kafka broker: localhost:9092 (when using docker compose use kafka:9092 inside containers)

Next steps / improvements

- Add update/delete endpoints and full event types
- Add schemas and validation
- Add idempotency and at-least-once processing handling
- Add Dockerfiles for each service so they can run as containers
