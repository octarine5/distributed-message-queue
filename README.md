# Distributed Message Queue

A Kafka-like distributed message queue system built in Python with FastAPI.

## Design Goals

- **Throughput**: 10M messages/second sustained ingestion rate
- **Scale**: 30 trillion records/year storage capacity
- **Durability**: At-least-once delivery guarantees with configurable acknowledgement modes
- **Fault Tolerance**: Partition replication, leader election, and crash recovery via checkpointing

## Features

- Topic partitioning with configurable partition counts and replication factors
- Consistent hashing for deterministic message-to-partition routing
- Consumer groups for parallel consumption with automatic rebalancing
- Back-pressure control with circuit breakers and per-topic rate limiting
- Append-only segment logs with log compaction and retention policies
- Periodic checkpointing of consumer offsets for crash recovery
- Broker coordination with in-memory metadata store

## Architecture

```
Producer --> [Consistent Hash Ring] --> Partition (Leader)
                                           |
                                    [Replication]
                                           |
                                    Partition (Follower)
                                           |
Consumer Group --> Consumer 1 --> Partition 0
               --> Consumer 2 --> Partition 1
               --> Consumer 3 --> Partition 2
```

## Quick Start

```bash
pip install -e ".[dev]"
uvicorn src.message_queue.app:app --reload
```

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | /topics | Create a new topic |
| GET | /topics | List all topics |
| DELETE | /topics/{id} | Delete a topic |
| POST | /publish/{topic} | Publish messages to a topic |
| POST | /subscribe/{topic}/{group} | Subscribe a consumer group |
| POST | /poll/{topic}/{group} | Poll messages from a topic |
| POST | /commit/{topic}/{group} | Commit consumer offsets |
| GET | /metrics | System metrics |
| GET | /health | Health check |

## Running Tests

```bash
pytest tests/ -v
```

---

## Source control & CI

This repo is part of the [project-archiving-logistics](https://github.com/octarine5/project-archiving-logistics) portfolio sweep. It ships with:

- **One-command local boot**: `make up` (docker-compose: service + Prometheus + Grafana)
- **GitHub Actions CI** ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) — lint + tests + Docker image build to GHCR
- **Nightly load test** ([`.github/workflows/loadtest.yml`](.github/workflows/loadtest.yml)) — locust → artifact CSVs (08:23 UTC daily)
- **Daily local sync** — uncommitted work gets auto-committed and pushed each morning by a launchd job in the archiving hub

## Sample artifacts

Sample request/response pairs (or evaluation outputs, for training projects) live in [`artifacts/samples/`](artifacts/samples/) — small, committed, illustrative.
