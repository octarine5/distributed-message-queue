"""Realistic traffic simulator for distributed-message-queue.

Differs from `locustfile.py` in three ways:
  1. Poisson arrivals (not closed-loop wait_time) — matches real internet traffic.
  2. Diurnal pattern — QPS rises and falls over a configurable cycle.
  3. Tail clients — a small fraction send 10x larger payloads, exposing tail latency.

Usage:
    python traffic_simulator.py --host http://localhost:8000 \
        --base-qps 1000 --peak-qps 10000 --cycle 600 --duration 1800

Outputs JSON-lines per request to stdout for ad-hoc analysis:
    {"t": 1.234, "method": "POST", "path": "/publish/...", "status": 200, "latency_ms": 12.3}

This is *not* a unit test — it's an exploratory traffic generator.
Hook a Prometheus scrape onto the service while running and capture the dashboard.

Endpoint mix weighted toward POST /publish/{topic_id} (60%) and POST /poll/{topic_id}/{group_id} (30%)
to match a realistic Kafka-like producer-heavy workload.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import sys
import time

import httpx

# ---- topic / group used by the simulator (must exist or be created on start) ----
TEST_TOPIC = "simtraffic-topic"
TEST_GROUP = "simtraffic-group"

# ---- request mix (must match service interface in docs/DESIGN.md) ----
# Weights tilted toward publish + poll, the two hot paths of a message queue.

def _publish_body() -> dict:
    return {
        "key": f"user-{random.randint(0, 10_000)}",
        "value": f"event-{random.randint(0, 10**9)}-ts-{time.time()}",
        "headers": {"source": "traffic_simulator"},
    }


def _commit_body() -> dict:
    return {
        "partition_id": random.randint(0, 11),
        "offset": random.randint(0, 10**6),
    }


REQUEST_MIX = [
    # weight, method, path, body_factory
    (60, "POST", f"/publish/{TEST_TOPIC}", _publish_body),
    (30, "POST", f"/poll/{TEST_TOPIC}/{TEST_GROUP}?max_messages=50", lambda: None),
    ( 5, "POST", f"/commit/{TEST_TOPIC}/{TEST_GROUP}", _commit_body),
    ( 2, "GET",  "/metrics", lambda: None),
    ( 1, "GET",  "/topics", lambda: None),
    ( 1, "GET",  "/health", lambda: None),
]

TAIL_CLIENT_FRACTION = 0.02  # 2% of publishes carry 10x payload
TAIL_PAYLOAD_MULTIPLIER = 10


def _pick_request() -> tuple[str, str, dict | None]:
    weights = [w for w, *_ in REQUEST_MIX]
    method, path, body_factory = random.choices(
        [(m, p, b) for _w, m, p, b in REQUEST_MIX], weights=weights, k=1
    )[0]
    body = body_factory()
    if body is not None and "value" in body and random.random() < TAIL_CLIENT_FRACTION:
        body["value"] = body["value"] + ("x" * (1024 * TAIL_PAYLOAD_MULTIPLIER))
    return method, path, body


def _diurnal_qps(t: float, base: float, peak: float, cycle: float) -> float:
    """Sinusoidal QPS oscillating between base and peak over `cycle` seconds."""
    amp = (peak - base) / 2
    mid = base + amp
    return mid + amp * math.sin(2 * math.pi * t / cycle)


async def _bootstrap(client: httpx.AsyncClient, host: str) -> None:
    """Ensure the test topic + group exist before firing traffic."""
    try:
        await client.post(
            f"{host}/topics",
            json={
                "topic_id": TEST_TOPIC,
                "partition_count": 12,
                "replication_factor": 3,
            },
            timeout=10.0,
        )
    except Exception:
        pass
    try:
        await client.post(
            f"{host}/subscribe/{TEST_TOPIC}/{TEST_GROUP}",
            json={"consumer_id": f"sim-{random.randint(0, 10**9)}"},
            timeout=10.0,
        )
    except Exception:
        pass


async def _fire(client: httpx.AsyncClient, host: str, t0: float) -> None:
    method, path, body = _pick_request()
    started = time.perf_counter()
    status = 0
    err = None
    try:
        if method == "GET":
            resp = await client.get(f"{host}{path}", timeout=10.0)
        else:
            resp = await client.request(method, f"{host}{path}", json=body, timeout=10.0)
        status = resp.status_code
    except Exception as e:  # noqa: BLE001
        status = -1
        err = str(e)[:200]
    latency_ms = (time.perf_counter() - started) * 1000
    record = {
        "t": round(time.time() - t0, 3),
        "method": method,
        "path": path,
        "status": status,
        "latency_ms": round(latency_ms, 2),
    }
    if err:
        record["error"] = err
    print(json.dumps(record), flush=True)


async def run(args: argparse.Namespace) -> None:
    t0 = time.time()
    end = t0 + args.duration
    limits = httpx.Limits(max_connections=args.concurrency, max_keepalive_connections=args.concurrency)
    async with httpx.AsyncClient(limits=limits) as client:
        await _bootstrap(client, args.host)
        next_fire = t0
        while time.time() < end:
            now = time.time()
            qps = _diurnal_qps(now - t0, args.base_qps, args.peak_qps, args.cycle)
            interval = random.expovariate(max(qps, 1e-3))  # Poisson inter-arrival
            next_fire += interval
            sleep_for = next_fire - time.time()
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)
            asyncio.create_task(_fire(client, args.host, t0))
        # let in-flight finish
        await asyncio.sleep(2.0)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--host", default="http://localhost:8000")
    p.add_argument("--base-qps", type=float, default=500, help="floor of diurnal cycle")
    p.add_argument("--peak-qps", type=float, default=5000, help="peak of diurnal cycle")
    p.add_argument("--cycle", type=float, default=300, help="diurnal cycle seconds")
    p.add_argument("--duration", type=float, default=600, help="total seconds to run")
    p.add_argument("--concurrency", type=int, default=500)
    args = p.parse_args()
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        sys.exit(0)


if __name__ == "__main__":
    main()
