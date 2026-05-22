# Distributed Message Queue — Proposal

> One-pager that answers: who needs this, how big is the prize, what infra leverage does the design unlock.

## 1. Business use case

**Problem.** Internal teams running event-driven workloads (clickstream, billing, ad-impression pipelines, microservice fan-out) currently pay managed-Kafka markups (MSK, Confluent Cloud) and still hit tail-latency cliffs on cross-AZ replication and rebalance storms. A self-hosted, partitioned, replicated queue with leader-election and circuit-breaker backpressure removes that markup, kills the rebalance tail, and exposes the same publish/subscribe surface engineering teams already know.

**Primary users / consumers.** Internal platform teams (ads, search, billing, telemetry) that today produce ~3M msg/s aggregate into managed Kafka; data-engineering teams sinking 30T msgs/year into the lakehouse; SRE on-call engineers who own the brokers.

**Existing alternatives.** Confluent Cloud / MSK (expensive, opaque tail), Apache Kafka self-hosted (operationally heavy, no built-in circuit breaker, rebalance storms), Pulsar (two-tier storage adds latency), AWS Kinesis (1 MB/s/shard cap, hard to scale). None combine consistent-hashing partition assignment + Raft leader election + circuit-breaker backpressure in a single, lightweight Python-controlled control plane.

**Success criteria (12-month).** 60% of internal eventing traffic migrated off managed Kafka; sustained 10M msg/s peak across the fleet; publish p99 < 20 ms and end-to-end p99 < 100 ms; cost-per-billion-msgs cut by 50% vs. Confluent Cloud baseline; zero committed-message loss across two AZ-failure game-days.

## 2. Opportunity sizing

| Layer | Definition | Value | Source / Assumption |
|---|---|---|---|
| **TAM** | Global messaging-as-a-service / event-streaming market | $15B by 2028 | IDC Worldwide Event Stream Processing forecast + Gartner streaming-data-platforms; ~22% CAGR off ~$5B 2023 base |
| **SAM** | Internal / private MQ deployments at $1B+ tech orgs | $4B | Filter TAM to self-managed + private-cloud segment (~27% of streaming spend per Confluent S-1 commentary) |
| **SOM** | Realistically capturable in 3 years | $40M | 1% of SAM via internal-only rollout + 2 design-partner external customers @ ~$2M ARR each |
| **Internal value** | Eng-hours saved + managed-Kafka markup avoided | $18M/yr | Current Confluent + MSK spend ~$24M/yr; 50% cost cut on 60% migrated traffic = $7.2M; + 20 SRE FTE @ $300k freed from rebalance-pager work = $6M; + lakehouse pipeline reliability lifts ~$5M of attributable revenue |

**Demand signal.** Ads pipeline (1.8M msg/s peak) and billing event bus (400k msg/s, durability-critical) have signed up as v1 design partners; telemetry team has committed to onboard if 30T msg/year capacity and 99.95% availability are demonstrated in pre-prod for 30 days.

## 3. Infra performance boost (quantified)

Baseline = current managed-Kafka production. Target = what this service unlocks.

| Metric | Baseline | Target (this service) | Δ | How |
|---|---|---|---|---|
| Publish latency (p99) | 65 ms | 20 ms | -69% | In-process consistent-hashing partitioner avoids broker-side metadata roundtrip; batched fsync on leader |
| End-to-end latency (p99) | 220 ms | 100 ms (<50 ms p50) | -55% | Raft leader replication w/ pipelined batches; no rebalance pause on consumer churn |
| Throughput | 3M msg/s aggregate | 10M msg/s aggregate (≥1M msg/s/partition) | +3.3× | Lock-free per-partition append log; zero-copy framing; circuit-breaker shields against producer overrun |
| Cost per billion msgs | $42 | $21 | -50% | Self-hosted on commodity hardware; no per-GB ingress charge; storage tiering to object store after 24h |
| Capacity (msgs/year) | ~10T | 30T | +3× | Horizontal partition scale-out + tiered cold storage |
| Availability | 99.9% | 99.95% | +0.05 pp (≈4× fewer minutes down) | 3-replica Raft groups, automated leader failover < 5s, circuit breaker prevents cascading overload |
| Committed message loss | "best effort" | 0 (committed offsets) | — | Quorum write (2/3 replicas) before ack; idempotent producer dedup window |

**Why these numbers are achievable.**
- Consistent-hashing partition assignment removes the broker-coordinator hop on publish (cuts ~30 ms off p99 vs. Kafka's metadata-driven path).
- Raft leader election with pipelined batched replication has been demonstrated at ~1M msg/s/partition in TiKV and CockroachDB; our per-partition log is simpler (append-only, no MVCC).
- Circuit-breaker backpressure (reject early, half-open probe) keeps the broker out of the goodput collapse regime that managed Kafka enters at ~80% saturation.

## 4. Risk & non-goals

- **Non-goals.** No exactly-once semantics in v1 (at-least-once + idempotent consumers only); no multi-region active-active (single-region with 3-AZ replication only); no schema registry (Bring Your Own Avro/Protobuf); no built-in stream-processing (Kafka Streams equivalent is out of scope).
- **Top risks.** (1) Raft implementation correctness — mitigated by Jepsen-style fault injection in CI; (2) circuit-breaker tuning causing false positives under bursty legit traffic — mitigated by adaptive thresholds and shadow-mode rollout; (3) operational maturity gap vs. Confluent — mitigated by 6-month dual-run before turning down managed clusters.
- **Migration cost.** ~12 producer/consumer teams need to swap clients (Kafka wire-protocol shim provided for the top-5 patterns); estimated 2 eng-weeks per team; total migration runway 6 months.

## 5. Decision asks

- [ ] Headcount: 6 eng for 12 months (4 backend, 1 SRE, 1 perf).
- [ ] Budget: $2.4M for infra (3 AZs × 30 brokers × c6i.4xlarge + object-store tier + observability stack).
- [ ] Cross-team dependency from: Networking (cross-AZ bandwidth provisioning), SRE platform (paging + runbook integration), Storage (tiered object-store quota).

---
*Last updated: 2026-05-20. Owner: di.wang2020@gmail.com.*
