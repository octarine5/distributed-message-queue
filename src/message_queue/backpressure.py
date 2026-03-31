"""Back-pressure mechanisms: rate limiting, circuit breaking, and flow control."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class CircuitState(Enum):
    CLOSED = "closed"      # Normal operation
    OPEN = "open"          # Failing — reject requests
    HALF_OPEN = "half_open"  # Testing recovery


class RateLimiter:
    """Token-bucket rate limiter.

    Tokens are replenished at *rate* tokens per second up to *capacity*.
    ``acquire`` returns True when a token is available, False otherwise.
    """

    def __init__(self, rate: float, capacity: int) -> None:
        self.rate = rate
        self.capacity = capacity
        self._tokens: float = float(capacity)
        self._last_refill: float = time.monotonic()

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
        self._last_refill = now

    def acquire(self, tokens: int = 1) -> bool:
        """Try to consume *tokens*. Returns True on success."""
        self._refill()
        if self._tokens >= tokens:
            self._tokens -= tokens
            return True
        return False

    @property
    def available_tokens(self) -> float:
        self._refill()
        return self._tokens


class CircuitBreaker:
    """Protects downstream systems by tripping when failures accumulate.

    * **CLOSED** — requests pass through; failures are counted.
    * **OPEN** — requests are rejected immediately for *reset_timeout* seconds.
    * **HALF_OPEN** — a single probe request is allowed; success closes, failure re-opens.
    """

    def __init__(
        self,
        failure_threshold: int = 5,
        reset_timeout: float = 30.0,
    ) -> None:
        self.failure_threshold = failure_threshold
        self.reset_timeout = reset_timeout
        self._state = CircuitState.CLOSED
        self._failure_count: int = 0
        self._last_failure_time: float = 0.0
        self._success_count: int = 0

    @property
    def state(self) -> CircuitState:
        if self._state == CircuitState.OPEN:
            if time.monotonic() - self._last_failure_time >= self.reset_timeout:
                self._state = CircuitState.HALF_OPEN
        return self._state

    def allow_request(self) -> bool:
        state = self.state
        if state == CircuitState.CLOSED:
            return True
        if state == CircuitState.HALF_OPEN:
            return True  # allow probe
        return False

    def record_success(self) -> None:
        self._failure_count = 0
        self._success_count += 1
        if self._state == CircuitState.HALF_OPEN:
            self._state = CircuitState.CLOSED

    def record_failure(self) -> None:
        self._failure_count += 1
        self._last_failure_time = time.monotonic()
        if self._failure_count >= self.failure_threshold:
            self._state = CircuitState.OPEN

    def reset(self) -> None:
        self._state = CircuitState.CLOSED
        self._failure_count = 0


class BackPressureController:
    """Coordinates rate limiting and circuit breaking for a producer pipeline.

    Combines a token-bucket rate limiter with a circuit breaker so that
    producers are slowed (rate-limited) or halted (circuit open) when the
    downstream system is struggling.
    """

    def __init__(
        self,
        rate: float = 1000.0,
        capacity: int = 5000,
        failure_threshold: int = 5,
        reset_timeout: float = 30.0,
    ) -> None:
        self.rate_limiter = RateLimiter(rate=rate, capacity=capacity)
        self.circuit_breaker = CircuitBreaker(
            failure_threshold=failure_threshold,
            reset_timeout=reset_timeout,
        )
        self._rejected_count: int = 0
        self._accepted_count: int = 0

    def try_acquire(self) -> bool:
        """Return True if the request should be allowed through."""
        if not self.circuit_breaker.allow_request():
            self._rejected_count += 1
            return False
        if not self.rate_limiter.acquire():
            self._rejected_count += 1
            return False
        self._accepted_count += 1
        return True

    def record_success(self) -> None:
        self.circuit_breaker.record_success()

    def record_failure(self) -> None:
        self.circuit_breaker.record_failure()

    @property
    def metrics(self) -> dict[str, Any]:
        return {
            "accepted": self._accepted_count,
            "rejected": self._rejected_count,
            "circuit_state": self.circuit_breaker.state.value,
            "available_tokens": self.rate_limiter.available_tokens,
        }
