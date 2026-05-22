# distributed-message-queue — SDLC & Usage

How code moves from idea to prod and how a new engineer / operator picks this service up.

## 1. Branching strategy

```
main           always green; tag = release
  feat/xxx     short-lived feature branches off main; squash-merge
  fix/xxx      bug-fix branches; same flow
  release/X.Y  rare; cut for stabilization just before a tag
```

Rules:
- `main` must be green: tests + lint + type-check must pass before merge.
- One PR = one logical change; don't pile unrelated fixes.
- Stale branches (>30 days) are pruned weekly.
- Schema changes to the on-disk log format require a `MAJOR` version bump and a migration note in the PR description.

## 2. Local setup (first 5 minutes)

```bash
git clone <repo>
cd distributed-message-queue
make install          # editable deps + dev extras
make up               # docker compose: broker + Prometheus + Grafana
make smoke            # curl /health + publish + poll
make test             # pytest unit + integration
make dev              # hot-reload uvicorn on :8000
```

If `make install` fails: ensure Python >= 3.11 and Docker is running.
Prometheus scrapes the broker at `http://broker:8000/metrics`; Grafana at `:3000` (default admin/admin).

## 3. Day-to-day developer flow

```mermaid
flowchart LR
    A[Write code] --> B[make test]
    B --> C[make load --duration 30s]
    C --> D[git commit + push]
    D --> E[Open PR]
    E --> F{CI green?}
    F -- yes --> G[Review]
    F -- no  --> A
    G --> H[Squash-merge to main]
    H --> I[Auto-deploy to staging]
    I --> J[Soak 1h + lag burn-down test]
    J --> K[Tag -> deploy to prod]
```

## 4. CI/CD (what runs on every PR)

| Stage | Gate | Tool | Fails the PR? |
|---|---|---|---|
| Lint | format + import order | `ruff` | yes |
| Type-check | static types | `mypy --strict` on `src/message_queue/` | yes |
| Unit tests | `tests/unit/` | `pytest` (target 90% line coverage on broker/partition/replication) | yes |
| Integration tests | `tests/integration/` — multi-broker, RF=3, kill-leader scenarios | `pytest -m integration` against docker compose | yes |
| Build container | `docker build` | docker buildx | yes |
| Smoke on built image | `/health` 200 + publish/poll round-trip | curl + httpx in CI | yes |
| Short load test | 30 s, 20 vusers, SLO gate from `loadtest/locustfile.py` | locust headless | yes (perf regression) |
| Chaos slice | kill 1 of 3 brokers mid-publish; verify zero data loss | `tests/chaos/` | yes |
| Image scan | CVE scan of built image | trivy | yes (high+critical) |
| Deploy to staging (on `main` merge only) | green checks | helm | no (manual rollback) |
| Smoke on staging | external probe of `/health` + publish 1 msg | curl + kcat-equivalent | yes |

CI config lives at `.github/workflows/ci.yml`.

Integration tests are **first-class** here, not optional. A message queue's bugs hide in multi-process state (replication, rebalance, failover) — unit tests can't catch them. Target ratio: 60% unit, 40% integration by test-runtime.

## 5. Release flow

```
feat/x merged -> main           -> auto deploy to staging   -> soak 1 h + lag-burndown test
                                                            v
                                   manual tag (semver)      -> auto deploy to prod (canary 5%, 30 min)
                                                            v
                                   monitor SLO burn 24h    -> if burn > 5x budget -> auto-rollback
```

Versioning: **semver**. PATCH for bug fixes, MINOR for backwards-compatible features (new endpoint, new config knob with default), MAJOR for breaking interface change. Wire-format changes to the on-disk log require MAJOR + migration tool.

## 6. Production usage / operator runbook

### Deploy

```bash
make k8s-up           # apply Namespace + StatefulSet (brokers) + Service + HPA (consumers)
kubectl -n dmq rollout status sts/dmq-broker
```

The brokers are a StatefulSet (stable IDs for replication assignments). Consumers run as a Deployment behind HPA on consumer-lag metric.

### Observe

```bash
make dash             # opens Grafana (lag, broker-cpu, replication-isr, publish-p99)
kubectl -n dmq logs -f sts/dmq-broker
```

Dashboard: `monitoring/grafana/dashboard.json`.
Prometheus rules: `monitoring/prometheus.yml`. Alert routes are stubbed; extract to `alerts.yml` for prod.

### Common operator tasks

| Task | Command |
|---|---|
| Restart a broker | `kubectl -n dmq delete pod dmq-broker-N` — STS recreates; replication catches up |
| Drain a broker (planned maintenance) | `kubectl exec dmq-broker-N -- mq broker drain` then delete pod |
| Scale consumers | `kubectl -n dmq scale deploy/dmq-consumer --replicas=N` (rebalance triggers automatically) |
| Add a topic | `mq topic create --name X --partitions 12 --rf 3` |
| Inspect lag | `mq lag --group <group_id>` or Grafana "Consumer lag" panel |

### Runbook — Broker failover

Symptom: alert "ISR shrunk" or "broker N unreachable > 60 s".

1. Confirm in Grafana: panel "Broker health" shows broker N red.
2. Check `kubectl describe pod dmq-broker-N` — usually node pressure, OOM, or disk full.
3. If pod is unhealthy, delete it: `kubectl delete pod dmq-broker-N`. StatefulSet recreates with the same identity; remaining replicas serve traffic; new pod catches up from the leader.
4. Verify ISR returns to full membership (`mq describe-topic --all | grep ISR`).
5. If catch-up is slow ( > 5 min for a < 1 GB log), check network between brokers — usually a misconfigured `NetworkPolicy`.
6. Post-mortem in `docs/incidents/YYYY-MM-DD.md`. RPO should be zero on RF >= 3; if any was lost, that's a SEV-1.

### Runbook — Consumer-group rebalance storm

Symptom: producers OK, but consumer lag climbs and rebalance counter spikes.

1. `mq describe-group <group_id>` — look for members joining/leaving in a loop.
2. Almost always a flaky consumer pod with a too-low session timeout. Bump `session.timeout.ms` to 30 s; restart consumers.
3. If a single partition is hot, check key distribution from producers — likely a single key generating the bulk of traffic.

### Runbook — Lag burn-down

Symptom: lag > SLO (60 s) and not recovering.

1. Check producer rate: is it a permanent step-up, or a burst? Grafana "Publish rate" panel.
2. If permanent: scale consumers — `kubectl scale deploy/dmq-consumer --replicas=2x`. Wait 5 min.
3. If consumer CPU is pegged but lag still climbs: bottleneck is downstream of the consumer (DB write, etc.). Page that team.
4. If consumer CPU is fine but lag climbs: a small subset of partitions is hot — repartition the topic with double the partition count (online operation; new partitions get new keys).
5. Document in incidents/.

## 7. Testing strategy

| Test type | Where | Trigger | Goal |
|---|---|---|---|
| Unit | `tests/unit/` | every PR | logic correctness (partitioner, ring, offset math) |
| Integration | `tests/integration/` | every PR | wired-up paths, multi-broker replication, rebalance |
| Load (smoke) | `loadtest/locustfile.py` 30 s | every PR | catch perf regression |
| Load (full) | `loadtest/locustfile.py` 5 min, 200 vusers | nightly | confirm SLO holds |
| Traffic sim | `loadtest/traffic_simulator.py` | weekly | realistic diurnal mix, hot-key clients |
| Chaos | `tests/chaos/` (toxiproxy + leader-kill) | pre-release | zero data loss on broker failover |

Heavy emphasis on unit + integration: this is the kind of system where bugs hide in concurrent state, not in a single function. Target 60/40 unit/integration runtime split.

## 8. Onboarding checklist (new engineer)

- [ ] Clone repo, run `make install up smoke`
- [ ] Read `docs/PROPOSAL.md` (business why)
- [ ] Read `docs/PRODUCT.md` (personas, roadmap)
- [ ] Read `docs/DESIGN.md` (system design + SLOs)
- [ ] Skim `docs/PERFORMANCE.md` (real numbers)
- [ ] Run `make load` and open Grafana — see your own traffic produce lag, then burn it down
- [ ] Pick a `good-first-issue` PR; ship one small change end-to-end
- [ ] Shadow on-call for one rotation; do at least one broker-restart in staging

---
*Last updated: 2026-05-21. Owner: di.wang2020@gmail.com.*
