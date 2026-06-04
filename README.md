# TimberMesh

TimberMesh is a distributed observability platform written in Go. It collects traces from microservices via OpenTelemetry, buffers telemetry through Kafka, indexes span metadata in Redis for fast queries, and tiers raw payloads to S3-compatible storage—without adding synchronous I/O to application request paths.

## Overview

| Component | Role |
|-----------|------|
| API Gateway, Auth, Inventory | Sample microservice mesh with W3C trace propagation |
| OpenTelemetry Collector | OTLP ingestion, batching, Kafka export |
| Kafka | Durable telemetry buffer |
| Aggregator | Concurrent consumer, Redis indexer, cold-storage tiering |
| Redis | Hot metadata index and trace graph queries |
| MinIO | Cold storage for compressed telemetry chunks |

```mermaid
flowchart LR
  Services[Microservices] -->|OTLP| Collector[OTel Collector]
  Collector --> Kafka[(Kafka)]
  Kafka --> Aggregator[Aggregator]
  Aggregator --> Redis[(Redis)]
  Aggregator --> MinIO[(MinIO)]
  Redis --> API[Trace API]
```

## Prerequisites

- Docker with Compose v2
- Go 1.22+ (optional, for local builds)

Ensure Docker is running and using the correct context:

```bash
docker context use default   # if Docker Desktop is not running
```

## Quick start

```bash
docker compose up -d --build
```

Wait for services to become healthy, then generate traffic:

```bash
curl -X POST http://localhost:8080/api/orders
curl http://localhost:8090/readyz
```

Query a distributed trace (replace with a `trace_id` from Redis):

```bash
curl -s http://localhost:8090/api/traces/<traceId> | jq .
```

## Services

| Service | Port | Description |
|---------|------|-------------|
| API Gateway | 8080 | `POST /api/orders` — orchestrates auth and inventory |
| Auth | 8081 | `POST /validate` |
| Inventory | 8082 | `POST /reserve`, `GET /items/{id}` |
| Aggregator | 8090 | `GET /api/traces/{id}`, `/metrics`, `/readyz` |
| OTel Collector | 4317, 4318 | OTLP gRPC / HTTP |
| Kafka | 9092 | Topic `timbermesh.telemetry.raw` |
| Redis | 6379 | Span metadata index |
| MinIO | 9000, 9001 | Console and S3 API (`timbermesh` / `timbermeshsecret`) |

## Local development

Start infrastructure only:

```bash
make infra-up
make build
```

Run each service in a separate terminal:

```bash
make run-auth
make run-inventory
make run-gateway
make run-aggregator
```

## Configuration

Common environment variables:

| Variable | Default | Used by |
|----------|---------|---------|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4318` | All services |
| `AUTH_SERVICE_URL` | `http://localhost:8081` | API Gateway |
| `INVENTORY_SERVICE_URL` | `http://localhost:8082` | API Gateway |
| `KAFKA_BROKERS` | `localhost:9092` | Aggregator |
| `REDIS_ADDR` | `localhost:6379` | Aggregator |
| `CHUNK_DATA_DIR` | `./data/chunks` | Aggregator |
| `S3_ENDPOINT` | `localhost:9000` | Aggregator |

## Operations

**Metrics** — `curl http://localhost:8090/metrics`

**Load testing** — `make load-k6` or `make load-vegeta` (see `scripts/load/`)

**Profiling** — `scripts/profiling/README.md`

**Kubernetes** — `deploy/k8s/` and `deploy/terraform/`

## Project structure

```
cmd/           Service entrypoints
internal/      Application logic (aggregator, gateway, auth, inventory)
deploy/        Docker, Kubernetes, Terraform
scripts/       Load tests and profiling guides
```
