# distributed-message-queue — Product Model

Companion to `PROPOSAL.md` (business anchor) and `DESIGN.md` (system design). Where the proposal answers *why-now / how-big*, this doc answers *who-buys / what-they-get / when*.

## 1. Personas

| Persona | Role | Pain we remove | Time-to-value we promise |
|---|---|---|---|
| Priya — Platform Engineer | Owns the internal messaging tier; allocates topics; sets quotas | Running and patching a 30-broker Kafka cluster across two regions; nights spent on ZooKeeper drift and ISR shrink-back | New tenant onboarded (topic, ACL, dashboard) in < 15 min via `mq topic create` |
| Alex — Application Engineer | Producer/consumer in product team; needs to fan out events | Has to learn a Kafka client; deal with rebalance pauses; debug consumer-group lag | First event published + consumed from a notebook in < 5 min using the HTTP/SDK |
| Sam — SRE on-call | Paged on lag spikes, broker crash, partition skew | No clear runbook; metrics scattered between JMX / kcat / cluster CLI | One Grafana dashboard with lag, broker health, replication state; one-line failover via `mq broker drain` |

## 2. Core jobs-to-be-done

1. **Publish a durable event in < 10 ms p99 from an app server** — measured by: producer client p99 latency on a 3-broker, RF=3 topic with 12 partitions.
2. **Consume with at-least-once, no duplicates within a committed offset** — measured by: end-to-end exactly-once-within-a-checkpoint integration test in `tests/`.
3. **Burn down a 10 M-message lag without operator intervention** — measured by: time from lag-alert firing to lag < 60 s, with horizontal-scale of consumer group.

## 3. Feature inventory & phasing

| # | Feature | Phase | Status | KPI it moves |
|---|---|---|---|---|
| F1 | Topics + partitions + consistent-hash key routing | MVP | shipped | producer p99 latency (DESIGN §6) |
| F2 | Consumer groups + rebalancing + offset commits | MVP | shipped | rebalance pause p99 |
| F3 | Replication (leader/follower, RF configurable per topic) | MVP | shipped | durability (RPO=0 on RF≥3) |
| F4 | Back-pressure circuit breaker (per-partition queue depth → 429) | MVP | shipped | broker stability under burst |
| F5 | Tiered storage (hot in-memory log, warm on disk) | v1.0 | in progress | cost per GB·month |
| F6 | Exactly-once via idempotent producer + txn id | v1.1 | planned | duplicate rate on retry |
| F7 | Multi-region active-active with conflict-free offsets | v2.0 | idea | regional RTO |

Legend: shipped · in progress · planned · idea · dropped

## 4. Roadmap (rolling 6 months)

```
2026-Q2 (now)        2026-Q3            2026-Q4            2027-Q1
MVP                  v1.0               v1.1               v2.0
topics, partitions   tiered storage     idempotent prod    multi-region A/A
consumer groups      schema registry    txn API            geo-aware routing
replication RF=3     mTLS + ACL         exactly-once       cross-region failover
back-pressure        admin CLI v2       lag auto-scaler    conflict-free offsets
```

## 5. Out of scope (deliberate non-goals)

- Kafka wire-protocol compatibility. We provide a clean HTTP + gRPC API; teams that need Kafka stay on Kafka.
- Stream-processing engine (no KSQL/Flink-equivalent). We are a transport; processors run separately.
- Per-message ACL. ACL is at the topic level — finer-grained access is the app's job.

## 6. Pricing / business model

Internal platform service. Chargeback model:

| Tier | Target persona | What's included | Price anchor |
|---|---|---|---|
| Shared | Hackweek / prototype | Shared cluster, 10 topics, 100 MB/s aggregate | $0 (cost-center absorbed) |
| Dedicated | Production team | Own namespace, quota'd throughput, dashboard | $0.04 per GB ingested + $50/topic/mo |
| Sovereign | Regulated workloads | Dedicated brokers, RF=5, audit log | Custom (true-cost + overhead) |

## 7. Adoption KPIs (product, not infra)

These complement the infra SLOs in `DESIGN.md`:

| Product KPI | Target (90 days post-launch) | Source |
|---|---|---|
| Weekly active producing teams | 25 | platform telemetry on topic owners |
| Time-to-first-success (clone → first published event) | < 5 min | onboarding instrumentation |
| Retention (Wk-4 / Wk-1 active teams) | >= 80% | weekly cohort |
| NPS from platform-engineer persona | >= 30 | quarterly survey |
| Cost per GB delivered | < $0.06 | billing × delivered-bytes counter |

## 8. Open product questions

- Do we let app teams self-serve topic creation, or gate behind platform-eng review for any partition count > 24?
- Should the back-pressure response be 429 (current) or block-on-quota? 429 is simpler but pushes complexity to clients.
- For tiered storage, do we want S3-direct read for consumers replaying old offsets, or always proxy through the broker?

---
*Last updated: 2026-05-21. Owner: di.wang2020@gmail.com.*
