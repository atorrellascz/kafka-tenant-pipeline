# Kafka Tenant Pipeline

A multi-tenant event streaming pipeline built to learn Kafka, Redis, and Kubernetes hands-on: three tenants producing simulated endpoint telemetry (process starts, network connections, file writes, registry changes, DNS queries), streamed through per-tenant Kafka topics, enriched with tenant metadata from Redis, and consumed with at-least-once guarantees.

## Stack

- **Kafka** — [Strimzi](https://strimzi.io/) operator, KRaft mode (no ZooKeeper), 3 brokers, per-tenant topics with ACLs and throughput quotas
- **Redis** — Sentinel-based HA (1 master + 2 replicas + 3 sentinel processes, quorum 2) for low-latency tenant metadata lookups
- **Go** — producers and consumers using [`franz-go`](https://github.com/twmb/franz-go) (Kafka client) and [`go-redis`](https://github.com/redis/go-redis)
- **Kubernetes** — one namespace per tenant plus `kafka`, `redis`, and `monitoring`; everything deployable on a local single-node cluster (Docker Desktop / kind / minikube)

## Architecture

```
Kubernetes Cluster
|
+-- namespace: kafka
|   +-- Strimzi Operator manages the Kafka lifecycle via CRDs
|   +-- broker-0/1/2 (StatefulSet pods, 2Gi PVC each)
|   |   Topics: tenant-abc-events, tenant-xyz-events, tenant-def-events
|   |   Each topic: 3 partitions, replication factor 3, min.insync.replicas 2
|   +-- KafkaUsers: tenant-abc, tenant-xyz, tenant-def (ACLs + throughput quotas)
|
+-- namespace: redis
|   +-- redis-sentinel-node-0 (master) + node-1/2 (replicas), sentinel process per pod
|   Data: tenant:abc -> {tier: enterprise, region: EU,   max_events_per_sec: 100}
|         tenant:xyz -> {tier: smb,        region: US,   max_events_per_sec: 20}
|         tenant:def -> {tier: enterprise, region: APAC, max_events_per_sec: 100}
|
+-- namespace: tenant-abc / tenant-xyz / tenant-def
    +-- producer-{tenant} — Go app, N events/sec -> tenant-{tenant}-events
    |   key=endpoint_id, acks=all, retries=5
    +-- consumer-{tenant} — Go app, group=processor-{tenant}
        -> GET tenant:{tenant} from Redis (~200µs lookup)
        -> enriches event with tier + region
        -> commits offset only after successful processing (at-least-once)
```

## Repository layout

```
producer/            Kafka producer (per-tenant telemetry generator) + Dockerfile + k8s manifests
consumer/             Kafka consumer (Redis-enriched processor) + Dockerfile + k8s manifests
examples/             Simplified standalone teaching variants:
  producer-simple/      minimal synchronous producer
  consumer-simple/      consumer with graceful shutdown (SIGTERM/SIGINT)
  consumer-batch/       batch processing + Redis pipelining (50x fewer round trips)
  workflows/simple/     sample CI/CD workflow (build -> image push -> GitOps-style deploy)
k8s/
  namespaces.yaml       one namespace per tenant + kafka/redis/monitoring
  kafka/                Strimzi Kafka cluster, topics, users (ACLs + quotas)
  redis/                single-instance Redis (local dev) and Redis Sentinel HA values
```

## Running it

```bash
go build ./producer/...
go build ./consumer/...

# or, once you have a Kafka cluster reachable:
KAFKA_BROKER=localhost:9092 go run ./producer
KAFKA_BROKER=localhost:9092 TENANT_ID=abc REDIS_ADDR=localhost:6379 go run ./consumer
```

To deploy the full stack on Kubernetes, apply manifests in this order: `k8s/namespaces.yaml` → `k8s/kafka/` (requires the [Strimzi operator](https://strimzi.io/docs/operators/latest/deploying) installed) → `k8s/redis/` → `producer/k8s/` and `consumer/k8s/`.

## What was tested

Everything above was exercised end-to-end on a local Kubernetes cluster (Docker Desktop, single node) with the full stack running: 3 Kafka brokers, 3 tenants with per-tenant ACLs/quotas, Redis Sentinel, and Go producers/consumers. Six scenarios were run live to validate the failure modes and scaling behavior a system like this actually needs to survive:

1. **Broker failure / leader election** — killed the partition leader broker mid-traffic. The consumer never stopped; a new leader was elected from the in-sync replica set within seconds, `LeaderEpoch` incremented (split-brain protection), and Strimzi recreated the pod automatically.
2. **Consumer lag / dead consumer recovery** — scaled a consumer to zero, let lag build up, then brought it back. It resumed exactly from the last committed offset — no message loss, no duplicates.
3. **Partition rebalance** — scaled a consumer group from 1 to 2 instances. Kafka triggered an automatic rebalance and split the 3 partitions 2+1 across the group.
4. **Fan-out** — pointed a second, independent consumer group at the same topic from offset 0. Same events, completely independent offsets — proving multiple downstream systems (detection, storage, alerting) can consume the same stream with zero coordination.
5. **Redis eviction / silent data loss** — filled Redis past a configured memory limit with `allkeys-lru` eviction enabled. Critical tenant metadata got silently evicted alongside disposable cache keys — a concrete demonstration of why cache and critical data should never share a Redis instance.
6. **Producer scale (10x)** — scaled producers 10x against a single consumer to induce lag, then scaled the consumer group up to match partition count (3) to recover full parallelism and stabilize lag.

## Notes

- Offsets are committed manually after successful processing (`MarkCommitRecords`), which gives at-least-once delivery: on failure, messages are reprocessed rather than lost.
- Hot data lives on local per-broker PVCs for fast I/O; the intent for a production setup would be tiered storage to object storage (e.g. S3) once data ages past the retention window, so fast local storage is only paid for on recent data.
- `redis.yaml` is a single-instance Redis for local development; `redis-sentinel-values.yaml` are Helm values for a Bitnami Redis chart with Sentinel enabled, for HA setups.
