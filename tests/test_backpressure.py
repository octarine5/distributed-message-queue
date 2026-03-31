"""Tests for back-pressure, rate limiting, and circuit breaker."""

import time

from message_queue.backpressure import (
    BackPressureController,
    CircuitBreaker,
    CircuitState,
    RateLimiter,
)


class TestRateLimiter:
    def test_acquire_within_capacity(self):
        rl = RateLimiter(rate=100.0, capacity=10)
        for _ in range(10):
            assert rl.acquire()

    def test_acquire_exceeds_capacity(self):
        rl = RateLimiter(rate=0.0, capacity=2)
        assert rl.acquire()
        assert rl.acquire()
        assert not rl.acquire()


class TestCircuitBreaker:
    def test_starts_closed(self):
        cb = CircuitBreaker(failure_threshold=3)
        assert cb.state == CircuitState.CLOSED

    def test_opens_after_threshold(self):
        cb = CircuitBreaker(failure_threshold=3, reset_timeout=60.0)
        for _ in range(3):
            cb.record_failure()
        assert cb.state == CircuitState.OPEN
        assert not cb.allow_request()

    def test_success_resets(self):
        cb = CircuitBreaker(failure_threshold=2)
        cb.record_failure()
        cb.record_success()
        assert cb.state == CircuitState.CLOSED


class TestBackPressureController:
    def test_try_acquire_ok(self):
        bpc = BackPressureController(rate=1000.0, capacity=100)
        assert bpc.try_acquire()

    def test_circuit_open_rejects(self):
        bpc = BackPressureController(
            rate=1000.0, capacity=100, failure_threshold=2, reset_timeout=60.0
        )
        bpc.record_failure()
        bpc.record_failure()
        assert not bpc.try_acquire()
        assert bpc.metrics["circuit_state"] == "open"
