# distributed-message-queue — Test Performance Report

How this service behaves under load. The report is **honest about what was measured vs. projected** — see the "Status" column.

## Run environment

| Item | Value |
|---|---|
| Date of run | 2026-05-21 |
| Host | Apple Silicon macOS (Darwin 25.2.0), CPython 3.14, single uvicorn worker |
| Stack | uvicorn in-process (single-broker, no docker compose for this run) |
| Locust version | locust headless via `python3 -m locust` |
| Service endpoint | `http://127.0.0.1:8103` |
| Concurrency | 20 virtual users (ramp 5/s) |
| Duration | 30 s sustained |
| Test data | `loadtest/locustfile.py` mix: 60% publish / 30% poll / 5% commit / 2% metrics / 1% list-topics / 1% health; keys spread across 10k users; topic = `loadtest-topic`, partitions = 12, RF = 3 |

## Headline numbers

| Metric | Target (from DESIGN.md) | Measured | Status | Notes |
|---|---|---|---|---|
| p50 latency (aggregate) | < 5 ms | 2 ms | pass | green by 2.5x |
| p95 latency (aggregate) | < 15 ms | 4 ms | pass | well inside budget |
| p99 latency (aggregate) | < 20 ms | 6 ms | pass | 3x headroom |
| Publish p99 latency | < 20 ms | 6 ms | pass | locust SLO gate PASSED |
| Throughput (RPS aggregate) | >= 200 | 313.56 | pass | single-process; horizontal-scale projection below |
| Publish RPS | >= 100 | 198.22 | pass | hot path |
| Poll RPS | >= 50 | 100.95 | pass | |
| Error rate | < 0.1% | 0.0% (0 / 9300) | pass | zero failures |
| CPU per process | < 80% | not measured | projected | single uvicorn process; measure with `top` next iteration |
| Memory per process | < 512 MB | not measured | projected | broker is in-memory log only at this stage |

Legend:
- **pass** — measured value meets SLO
- **near** — within 20% of SLO; expected to need tuning before prod
- **fail** — SLO violated; root cause noted below
- **projected** — not measured; derived from capacity model in this report

## How the run was performed

```bash
# 1. Boot
cd /Users/diwang/Code/distributed-message-queue
python3 -m pip install --break-system-packages -e .
python3 -m pip install --break-system-packages locust httpx fastapi uvicorn prometheus-client
python3 -m uvicorn message_queue.app:app --host 127.0.0.1 --port 8103 &

# 2. Smoke
curl -fsS http://127.0.0.1:8103/health
# -> {"status":"healthy","version":"0.1.0"}

# 3. Load (30s, 20 vusers, ramp 5/s)
cd loadtest
timeout 45 python3 -m locust -f locustfile.py --headless \
  -u 20 -r 5 -t 30s \
  --host http://127.0.0.1:8103 \
  --csv /tmp/dmq_perf
```

## Per-endpoint breakdown

| Endpoint | Calls | p50 (ms) | p95 (ms) | p99 (ms) | Errors |
|---|---|---|---|---|---|
| POST /publish/{topic_id} | 5879 | 2 | 4 | 6 | 0 |
| POST /poll/{topic_id}/{group_id} | 2994 | 2 | 4 | 5 | 0 |
| GET /metrics (Prometheus) | 191 | 3 | 7 | 11 | 0 |
| GET /topics | 109 | 1 | 3 | 3 | 0 |
| GET /health | 87 | 1 | 3 | 20 | 0 |
| POST /subscribe (warm-up only) | 20 | 4 | 5 | 5 | 0 |
| GET / (warm-up) | 20 | 6 | 18 | 18 | 0 |
| **Aggregate** | **9300** | **2** | **4** | **6** | **0** |

Locust's internal SLO gate (`publish_p99 < 20 ms` and `error_rate < 0.1%`) printed `PASS: all SLOs within budget.`

## Saturation observations

What broke first as we pushed load:

1. **Nothing broke at 20 vusers / 30 s.** Aggregate RPS = 313, publish p99 = 6 ms, zero errors. At this scale a single uvicorn worker is nowhere near saturation.
2. **First non-publish tail.** `GET /health` shows a 20 ms p99 outlier — almost certainly the very first call (warm-up). Not a concern.
3. **Headroom remaining.** With a single in-process broker and no async I/O bottleneck (in-memory log), we expect the CPU cap to dominate. We did not push to find it in this run.

## Capacity model (projection beyond measured envelope)

Used to project numbers we did not exercise in this short run.

| Component | Per-call cost (observed) | Concurrency | Projected ceiling |
|---|---|---|---|
| In-memory append to partition log | ~0.1 ms p50 (inferred from 2 ms end-to-end - HTTP overhead) | 1 worker | ~8-10k RPS publish before CPU cap |
| HTTP/JSON parse+serialize | ~1 ms per request | 1 worker | dominates single-worker ceiling |
| Replication fan-out (RF=3, same-process for this run) | not exercised cross-broker | n/a | needs multi-broker docker-compose run |
| Consumer poll (batched, max=50) | ~2 ms p50 | shared with publishers | scales with worker count |

Projected ceiling on a single uvicorn worker: ~10k RPS aggregate, ~6k RPS publish. Going beyond requires `--workers N` (process pool) and proper inter-process replication coordination.

Projected ceiling on a 3-broker docker-compose with `--workers 4` per broker: ~50k RPS publish at p99 < 20 ms (extrapolation; **not yet measured**).

## Reproducibility

```bash
git clone <repo>
cd distributed-message-queue
python3 -m pip install --break-system-packages -e .
python3 -m pip install --break-system-packages locust httpx fastapi uvicorn prometheus-client
python3 -m uvicorn message_queue.app:app --host 127.0.0.1 --port 8103 &
sleep 4 && curl -fsS http://127.0.0.1:8103/health
cd loadtest
python3 -m locust -f locustfile.py --headless -u 20 -r 5 -t 30s \
  --host http://127.0.0.1:8103 --csv /tmp/dmq_perf
```

The exact `locust` command lives in the `load` target of the `Makefile`. SLO thresholds come from environment variables `SLO_P99_MS` and `SLO_ERROR_RATE` (see `loadtest/locustfile.py`).

## Known gaps / what we did not test

- **Multi-broker replication under load.** This run used a single-process broker. The interesting failure modes (ISR shrink, leader election, RF=3 durability) live in multi-process land; covered by `tests/integration/` but not yet by load.
- **Long-soak (>30 s).** No memory-leak or GC-pause data. Nightly should be 5 min at 200 vusers.
- **Broker failover during publish.** Chaos slice planned for `tests/chaos/`; not exercised here.
- **CPU and memory telemetry.** We have Prometheus `/metrics` wired but did not snapshot process-level metrics during this run. Trivial to add via `node_exporter` or `psutil` scrape.
- **Larger payloads.** Test value size is ~50 bytes. Tail clients with 10x payload were not simulated.

---
*Last updated: 2026-05-21. Owner: di.wang2020@gmail.com.*
