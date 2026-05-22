"""Stress test harness for distributed-message-queue.

Run modes:
    # Headless smoke (1 user, 30s)
    locust -f locustfile.py --headless -u 1 -r 1 -t 30s --host http://localhost:8000

    # Ramp to 200 users over 1 min, hold 5 min (CI / pre-release gate)
    locust -f locustfile.py --headless -u 200 -r 4 -t 6m --host http://localhost:8000 \
        --html report.html --csv stress

    # Interactive UI
    locust -f locustfile.py --host http://localhost:8000
    # then open http://localhost:8089

Pass / fail thresholds are enforced via --stop-timeout and the on_test_stop hook below.
SLO assertions (publish p99 < 20 ms, error rate < 0.1%) match docs/DESIGN.md.

Endpoint mix is weighted toward POST /publish/{topic_id} (60%) and POST /poll/{topic_id}/{group_id} (30%) —
these are the hot paths for a Kafka-like queue. Topic-management endpoints are light traffic.
"""

from __future__ import annotations

import json
import os
import random
import time

from locust import HttpUser, between, events, task

# --- SLO thresholds (keep in sync with docs/DESIGN.md) -----------------------
P99_LATENCY_MS_BUDGET = float(os.environ.get("SLO_P99_MS", "20"))  # publish p99 < 20 ms
ERROR_RATE_BUDGET = float(os.environ.get("SLO_ERROR_RATE", "0.001"))  # 0.1%
# ---------------------------------------------------------------------------

# Fixed test topic so /publish, /subscribe, /poll, /commit all share state.
TEST_TOPIC = os.environ.get("LOAD_TOPIC", "loadtest-topic")
TEST_GROUP = os.environ.get("LOAD_GROUP", "loadtest-group")
PARTITION_COUNT = int(os.environ.get("LOAD_PARTITIONS", "12"))
REPLICATION_FACTOR = int(os.environ.get("LOAD_REPLICATION", "3"))


class MessageQueueUser(HttpUser):
    """One simulated producer+consumer client of the message queue."""

    # think-time between tasks; tight to push throughput close to broker limits
    wait_time = between(0.01, 0.1)

    def on_start(self) -> None:
        # warm-up: hit health and ensure the test topic exists.
        self.client.get("/health", name="00_warmup")
        # idempotent topic create — 409 if already there, which we tolerate.
        self.client.post(
            "/topics",
            json={
                "topic_id": TEST_TOPIC,
                "partition_count": PARTITION_COUNT,
                "replication_factor": REPLICATION_FACTOR,
            },
            name="00_create_topic",
            catch_response=True,
        )
        # join the group so /poll has assignments.
        self.consumer_id = f"consumer-{random.randint(0, 10**9)}"
        self.client.post(
            f"/subscribe/{TEST_TOPIC}/{TEST_GROUP}",
            json={"consumer_id": self.consumer_id},
            name="00_subscribe",
        )
        self._last_committed: dict[int, int] = {}

    # ---- task mix — weights = relative frequency ----
    # Weighted heavily toward /publish (producer hot path) and /poll (consumer hot path).

    @task(60)
    def publish(self) -> None:
        """POST /publish/{topic_id} — producer hot path."""
        payload = {
            # vary the key so consistent-hash distribution actually spreads across partitions
            "key": f"user-{random.randint(0, 10_000)}",
            "value": f"event-{random.randint(0, 10**9)}-ts-{time.time()}",
            "headers": {"source": "locust", "type": "click"},
        }
        self.client.post(
            f"/publish/{TEST_TOPIC}",
            json=payload,
            name="POST /publish/{topic_id}",
        )

    @task(30)
    def poll(self) -> None:
        """POST /poll/{topic_id}/{group_id} — consumer hot path."""
        with self.client.post(
            f"/poll/{TEST_TOPIC}/{TEST_GROUP}?max_messages=50",
            name="POST /poll/{topic_id}/{group_id}",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                try:
                    msgs = resp.json()
                    # remember the highest offset per partition so commit makes sense
                    for m in msgs:
                        pid = m.get("partition_id")
                        off = m.get("offset")
                        if pid is not None and off is not None:
                            prev = self._last_committed.get(pid, -1)
                            if off > prev:
                                self._last_committed[pid] = off
                except (ValueError, TypeError):
                    pass

    @task(5)
    def commit(self) -> None:
        """POST /commit/{topic_id}/{group_id} — periodic offset commits."""
        if not self._last_committed:
            return
        pid, off = random.choice(list(self._last_committed.items()))
        self.client.post(
            f"/commit/{TEST_TOPIC}/{TEST_GROUP}",
            json={"partition_id": pid, "offset": off},
            name="POST /commit/{topic_id}/{group_id}",
        )

    @task(2)
    def metrics(self) -> None:
        """GET /metrics — scrape simulation."""
        self.client.get("/metrics", name="GET /metrics")

    @task(1)
    def list_topics(self) -> None:
        """GET /topics — control-plane traffic."""
        self.client.get("/topics", name="GET /topics")

    @task(1)
    def health(self) -> None:
        # tiny background liveness probe so health surface is also stressed
        self.client.get("/health", name="GET /health")


# --- SLO assertion at end of test --------------------------------------------


@events.test_stop.add_listener
def _check_slo(environment, **_kwargs) -> None:
    stats = environment.runner.stats.total
    if stats.num_requests == 0:
        return

    p99 = stats.get_response_time_percentile(0.99) or 0
    err_rate = stats.num_failures / stats.num_requests

    # Pull the publish-specific p99 too, since that's the SLO that matters.
    publish_entry = environment.runner.stats.get("POST /publish/{topic_id}", "POST")
    publish_p99 = publish_entry.get_response_time_percentile(0.99) if publish_entry and publish_entry.num_requests else None

    summary = {
        "requests": stats.num_requests,
        "failures": stats.num_failures,
        "error_rate": err_rate,
        "p50_ms": stats.get_response_time_percentile(0.50),
        "p95_ms": stats.get_response_time_percentile(0.95),
        "p99_ms": p99,
        "publish_p99_ms": publish_p99,
        "rps": stats.total_rps,
        "slo_publish_p99_budget_ms": P99_LATENCY_MS_BUDGET,
        "slo_error_budget": ERROR_RATE_BUDGET,
    }
    print("\n=== SLO REPORT ===")
    print(json.dumps(summary, indent=2, default=float))

    failed = False
    if publish_p99 is not None and publish_p99 > P99_LATENCY_MS_BUDGET:
        environment.process_exit_code = 1
        failed = True
        print(f"FAIL: publish p99 {publish_p99:.1f}ms > budget {P99_LATENCY_MS_BUDGET}ms")
    if err_rate > ERROR_RATE_BUDGET:
        environment.process_exit_code = 1
        failed = True
        print(f"FAIL: error_rate {err_rate:.4%} > budget {ERROR_RATE_BUDGET:.4%}")
    if not failed:
        print("PASS: all SLOs within budget.")
