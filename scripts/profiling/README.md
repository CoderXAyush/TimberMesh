# Aggregator profiling (Phase 5)

## Prerequisites

- Aggregator running with `AGGREGATOR_PPROF=true` (default)
- Load test running (`scripts/load/k6-gateway.js` or `vegeta.sh`)

## CPU profile (30s under load)

```bash
go tool pprof -http=:6060 "http://localhost:8090/debug/pprof/profile?seconds=30"
```

## Heap profile

```bash
go tool pprof -http=:6060 http://localhost:8090/debug/pprof/heap
```

## Mutex / block contention

```bash
curl -o mutex.prof "http://localhost:8090/debug/pprof/mutex"
go tool pprof -http=:6060 mutex.prof
```

## Goroutine dump

```bash
curl http://localhost:8090/debug/pprof/goroutine?debug=2
```

## What to look for

| Symptom | Likely cause |
|---------|----------------|
| High `proto.Unmarshal` | OTLP parse hot path — tune pool sizes or batch size |
| Redis `HSet` / `Pipeline` | Indexer bottleneck — pipeline batching or Redis connection pool |
| Channel `send` in fetch loop | Job queue backpressure — increase `AGGREGATOR_WORKERS` or `AGGREGATOR_JOB_BUFFER` |
| `gzip` / `Write` | Chunk writer I/O — SSD path or async offload |
| Growing goroutines | Worker leak or hung Redis — check `goroutine` profile |

## Prometheus metrics

```bash
curl -s http://localhost:8090/metrics | grep timbermesh_
```

Key series:

- `timbermesh_spans_indexed_total`
- `timbermesh_kafka_messages_failed_total`
- `timbermesh_consumer_job_queue_depth`
