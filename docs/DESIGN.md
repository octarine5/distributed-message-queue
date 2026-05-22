# Distributed Message Queue — Design Doc

Companion to `PROPOSAL.md`. Covers the four engineering anchors:
**(1) Service KPIs** · **(2) Interface** · **(3) Modules** · **(4) Key design decisions**.

## 1. Service KPIs (SLOs / SLIs)

| Tier | Metric | Target | Measurement | Error budget | Alert at |
|---|---|---|---|---|---|
| Latency | publish p50 | < 5 ms | `http_request_duration_seconds{path="/publish/{topic_id}",quantile="0.5"}` | — | p50 > 10 ms for 5 min |
| Latency | publish p99 | < 20 ms | `http_request_duration_seconds{path="/publish/{topic_id}",quantile="0.99"}` | 0.1% requests | p99 > 20 ms for 10 min |
| Latency | end-to-end p99 (publish → poll) | < 100 ms | `e2e_delivery_seconds{quantile="0.99"}` | 0.5% messages | p99 > 100 ms for 10 min |
| Throughput | sustained msg/s per partition | ≥ 1,000,000 | `rate(messages_published_total[1m])` by partition | — | < 80% target for 10 min |
| Throughput | aggregate fleet | ≥ 10,000,000 msg/s peak | `sum(rate(messages_published_total[1m]))` | — | < 7M msg/s peak for 1 day |
| Durability | replicas per partition | ≥ 3 | `partition_replica_count` | 0 partitions <3 | any partition < 3 replicas for 5 min |
| Durability | committed message loss | 0 | `committed_messages_lost_total` | 0 | any non-zero increment |
| Availability | success rate | ≥ 99.95% | `1 - rate(http_requests_total{status=~"5.."}[5m]) / rate(http_requests_total[5m])` | 21.6 min/month | < 99.9% for 5 min |
| Cost | $ / billion msgs | < $21 | (compute$ + storage$ + egress$) / msgs | — | > 1.5× target for 1 day |
| Saturation | CPU per broker | < 70% sustained | `avg(rate(process_cpu_seconds_total[1m]))` | — | > 85% for 10 min |
| Saturation | circuit-breaker trips | < 0.05% of publishes | `rate(circuit_breaker_open_total[5m]) / rate(http_requests_total{path="/publish/{topic_id}"}[5m])` | — | > 0.5% for 5 min |
| Freshness | replication lag (leader → follower) | < 50 ms | `replication_lag_seconds` | — | > 500 ms for 5 min |

**SLO derivation.** Publish p99 < 20 ms comes from the upstream ads pipeline budget (200 ms total, of which queue gets 10%). End-to-end p99 < 100 ms is the billing event-bus reconciliation SLA (5 min freshness window with 50× safety margin). Durability target of 0 committed loss is a hard requirement from billing and finance teams. 99.95% availability matches the SLA we offer external design partners; the 21.6 min/month budget covers planned maintenance + one unplanned AZ event.

## 2. Interface

### 2.1 REST API (OpenAPI summary)

| Method | Path | Purpose | Request | Response | Errors |
|---|---|---|---|---|---|
| GET  | `/health`  | Liveness | — | `{"status":"healthy","version":"0.1.0"}` | 503 |
| GET  | `/ready`   | Readiness (Raft quorum + storage up?) | — | `{"ready":true,"deps":{"raft":"ok","storage":"ok"}}` | 503 |
| GET  | `/metrics` | Prometheus exposition | — | text/plain | — |
| POST | `/topics` | Create topic with partition/replication factor | `{"topic_id":"clicks","partition_count":12,"replication_factor":3}` | `{"topic_id":"clicks","partitions":[...]}` | 409 conflict |
| GET  | `/topics` | List topics | — | `[{"topic_id":"...","partitions":N,...}]` | — |
| DELETE | `/topics/{topic_id}` | Delete topic | — | `{"topic_id":"...","deleted":true}` | 404 |
| POST | `/publish/{topic_id}` | Append message (consistent-hash route to partition) | `{"value":"...","key":"user-42","headers":{}}` | `{"topic_id":"...","offset":12345}` | 404 topic, 429 breaker open, 503 no leader |
| POST | `/subscribe/{topic_id}/{group_id}` | Join consumer group | `{"consumer_id":"c-1"}` | `{"consumer_id":"...","assignments":[...]}` | 404 |
| POST | `/poll/{topic_id}/{group_id}` | Long-poll for messages (max_messages query) | — | `[{"offset":N,"key":"...","value":"...","headers":{}}]` | 404 |
| POST | `/commit/{topic_id}/{group_id}` | Commit consumer offset | `{"partition_id":3,"offset":12345}` | `{"status":"committed"}` | 404, 409 stale offset |

Full schema: served by FastAPI at `GET /openapi.json` and `GET /docs` (Swagger UI).

### 2.2 Event interface

| Topic / Stream | Direction | Schema | Partition key | Retention |
|---|---|---|---|---|
| `<user-topic>` | in (producer) → out (consumer) | bytes value + optional string key + headers dict | consistent hash of `key` (round-robin if absent) | 7 days hot, 90 days cold (object-store tier) |
| `__consumer_offsets` | internal | `{group_id, topic, partition, offset}` | `group_id` | infinite (compacted) |
| `__raft_log` | internal | Raft log entries (AppendEntries) | partition leader | until snapshot + 1h |

### 2.3 Backwards-compatibility policy

- Additive only within a major version (new optional fields OK, no field removals).
- Deprecation window: 1 release / 90 days.
- Breaking changes go via `/v2/` prefix; old `/v1/` kept for ≥ 6 months.
- Wire format (message value) is opaque bytes — clients own schema evolution.

## 3. Module map

```
src/message_queue/
├── app.py             # FastAPI app factory, wiring
├── routes.py          # HTTP handlers (thin)
├── broker.py          # Top-level orchestrator: topics, publish, subscribe, poll, commit
├── topic.py           # Topic metadata + partition list
├── partition.py       # Per-partition append log + offset tracking
├── producer.py        # Consistent-hashing partition selection
├── consumer.py        # Consumer groups, assignment, fetch
├── replication.py     # Raft-based leader election + log replication
├── storage.py         # Durable append-only log on local disk; segment rotation
├── backpressure.py    # Circuit breaker (closed / open / half-open)
└── observability.py   # Metrics + tracing instrumentation (from monitoring/)
```

10 modules. Module path for `uvicorn`: **`message_queue.app:app`**.

| Module | Responsibility | Stable contract | Notes |
|---|---|---|---|
| `routes.py` | HTTP serialization, status codes | HTTP path → handler | Thin; no business logic |
| `broker.py` | Orchestrates topics, partitions, replicas, consumer groups | `publish`, `subscribe`, `poll`, `commit`, `create_topic` | Single in-process broker per node |
| `topic.py` | Topic + partition metadata | topic_id, partition_count, replication_factor | Immutable after creation (except resize via repartition op) |
| `partition.py` | Append-only log, offset assignment | `append(record) -> offset`, `read(from_offset, max)` | Hot path — micro-optimized |
| `producer.py` | Map (key → partition) via consistent hash ring | `route(topic, key) -> partition_id` | 256-vnode ring; stable across rebalance |
| `consumer.py` | Group membership, assignment, fetch cursor | `subscribe`, `poll`, `commit` | At-least-once; idempotent consumer side |
| `replication.py` | Raft term, vote, AppendEntries, leader failover | `propose(entry)`, `is_leader()` | Quorum write before ack |
| `storage.py` | Segment files on disk; fsync policy | `append`, `read`, `truncate`, `compact` | fsync every N msgs or T ms |
| `backpressure.py` | Per-partition circuit breaker | `allow() -> bool`, `record_success/failure` | Thresholds: 50% err rate over 100 samples = OPEN |
| `observability.py` | Metric definitions, OTel spans | metric names + labels | Imported by every module that records latency |

Dependency direction: `routes → broker → {topic, producer, consumer, replication} → {partition, backpressure} → storage`. No back-edges.

## 4. Key design decisions (ADR-lite)

### ADR-001 — Consistent hashing for partition assignment

- **Context.** Producers need a deterministic, low-cost way to map a message key → partition. Solution must survive partition-count changes without remapping every key.
- **Options considered.**
  1. Modulo hash (`hash(key) % N`) — simple, but every key remaps when `N` changes.
  2. Consistent hashing with vnodes (256 vnodes per physical partition) — only `1/N` keys remap on resize.
  3. Range partitioning by key prefix — best for ordered scans, but creates hot partitions on skewed keys.
- **Decision.** Consistent hashing with 256 vnodes per partition.
- **Trade-off accepted.** Slightly higher CPU per publish (~200 ns hash + ring lookup vs. ~20 ns modulo). Worth it: partition resize during ads-pipeline scale-out events is a routine operation.
- **Reversal cost.** Medium. Producer-side change only; consumers don't care about the mapping. Would require a coordinated client-library bump.

### ADR-002 — At-least-once delivery with idempotent consumers

- **Context.** Need to choose between at-most-once (data loss OK), at-least-once (duplicates OK), or exactly-once (expensive, requires transactional broker + consumer).
- **Options considered.**
  1. At-most-once — fastest, but billing/finance teams reject any committed-message loss.
  2. At-least-once + consumer-side idempotency (dedup on `(topic, partition, offset)`) — duplicates tolerated, no broker-side transaction.
  3. Exactly-once (Kafka-style transactions) — ~30% throughput cost, complex client coordination.
- **Decision.** At-least-once. Document the contract; ship a reference idempotent-consumer helper that uses `(topic, partition, offset)` as the dedup key against the consumer's own store.
- **Trade-off accepted.** Consumers must build idempotency; they cannot rely on the broker to dedupe.
- **Reversal cost.** High. Switching to exactly-once would touch the wire protocol, the leader-replication path, and every consumer.

### ADR-003 — Circuit breaker over backpressure-by-rejection

- **Context.** Under producer overrun, the broker can (a) accept everything and collapse, (b) reject 429 on every overflow request, or (c) trip a circuit breaker that rejects fast for a cool-down window before half-open probing.
- **Options considered.**
  1. Naive 429 on queue-full — caller retry storms make the collapse worse.
  2. Token-bucket rate limiter — smooths bursts but doesn't react to broker health (replication lag, disk fsync stall).
  3. Circuit breaker (closed → open → half-open) driven by error-rate + latency thresholds — fails fast, allows recovery probes, integrates with producer SDK retry/backoff.
- **Decision.** Circuit breaker per partition. Thresholds: ≥50% errors over 100 requests OR p99 latency > 2× SLO for 10 s → OPEN for 5 s → HALF-OPEN single probe → CLOSED on success.
- **Trade-off accepted.** Brief loss of write availability for the affected partition during the OPEN window (~5 s). Producers can fall back to neighbor partitions if `key` allows it.
- **Reversal cost.** Low. Self-contained in `backpressure.py`; can swap to token-bucket without touching the publish path contract.

### ADR-004 — Leader-election via Raft over Paxos

- **Context.** Each partition has 3 replicas; need a leader for ordering writes and handling failover.
- **Options considered.**
  1. Multi-Paxos — proven, but operationally complex; few production Python implementations.
  2. Raft — simpler invariants (strong leader, term-based log matching), good tooling (etcd-raft, hraft, jepsen-tested).
  3. ZooKeeper-style ZAB — requires running ZK separately; another ops surface.
- **Decision.** Raft per partition (one Raft group per partition; brokers run many groups).
- **Trade-off accepted.** Slightly higher write latency than Multi-Paxos in theory (one round-trip to majority); offset by simpler implementation and Jepsen-verified reference implementations.
- **Reversal cost.** High. `replication.py` is the contract; swapping consensus protocols would touch every replication test and the recovery path.

## 5. Failure modes & mitigations

| Failure | Detection | Mitigation | Owner |
|---|---|---|---|
| Leader broker AZ outage | Raft heartbeat miss, replication lag spike | Followers elect new leader within 5 s; producers retry via SDK with exponential backoff | service |
| Disk fsync stall on leader | publish p99 alert, fsync latency histogram | Circuit breaker opens; new leader elected if stall > 30 s | platform |
| Producer overrun (>10M msg/s) | breaker open rate > 0.5% | Circuit breaker rejects fast; ads SDK falls back to neighbor partition | service |
| Consumer-group rebalance storm | rebalance count > 5/min | Sticky assignment + cooperative rebalance; rate-limit join requests | service |
| Replication lag > 500 ms | `replication_lag_seconds` alert | Page on-call; check follower disk + cross-AZ bandwidth | SRE |
| Pod OOM | restart count alert | Memory request bump; investigate retained segment buffers | platform |
| Storage segment corruption | CRC mismatch on read | Truncate to last good offset; refill from a healthy replica | service |
| Clock skew breaks Raft term order | clock-skew alert | NTP enforcement; reject votes from peers with > 500 ms skew | SRE |

## 6. Open questions

- Should the wire protocol expose Kafka compatibility (allowing librdkafka clients) in v1, or is the native HTTP+gRPC interface sufficient for the design-partner cohort?
- Tiered storage to object store: do we move whole segments (simpler) or compact-then-offload (more efficient)?
- Cross-region async replication: in scope for v2, or a separate sibling service?

---
*Last updated: 2026-05-20. Owner: di.wang2020@gmail.com.*
