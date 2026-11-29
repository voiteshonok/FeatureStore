"""Per-process Redis circuit breaker (ADR-023).

One breaker lives in each API worker. A probe is allowed once per open
interval, and only one probe is in flight.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from redis.exceptions import RedisError, ResponseError

State = Literal["closed", "open", "half_open"]


@dataclass(frozen=True)
class Transition:
    """One breaker state change."""

    previous: State
    current: State
    reason: str


def is_breaker_failure(exc: BaseException) -> bool:
    """Errors that count toward opening the breaker.

    ``ResponseError`` is a bug (script or key type), not Redis being down.
    It is checked first because it is a ``RedisError``.
    ``StoreUninitialized`` (missing ``fs:meta``) is not a Redis outage.
    """
    if isinstance(exc, ResponseError):
        return False
    # Local import avoids a cycle with freshness → windows.
    from features.freshness import StoreUninitialized

    if isinstance(exc, StoreUninitialized):
        return False
    return isinstance(exc, (TimeoutError, ConnectionError, OSError, RedisError))


class CircuitBreaker:
    """Closed, open, and half-open, with an injectable clock."""

    def __init__(
        self,
        failures: int,
        open_s: float,
        close_after: int,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._failure_limit = failures
        self._open_s = open_s
        self._close_after = close_after
        self._clock = time.monotonic if clock is None else clock
        self._state: State = "closed"
        self._failures = 0
        self._successes = 0
        self._open_until = 0.0
        self._probe = False
        self.transition: Transition | None = None

    @property
    def state(self) -> State:
        return self._state

    def allow(self) -> bool:
        """Whether this request may call Redis."""
        self.transition = None
        if self._state == "closed":
            return True
        if self._state == "open":
            if self._clock() < self._open_until:
                return False
            self._move("half_open", "open_elapsed")
            self._probe = True
            return True
        if self._probe:
            return False
        self._probe = True
        return True

    def record_success(self) -> None:
        """A Redis call finished. Half-open needs ``close_after`` probes."""
        self.transition = None
        if self._state == "closed":
            self._failures = 0
            return
        if self._state != "half_open":
            return
        self._probe = False
        self._successes += 1
        if self._successes >= self._close_after:
            self._failures = 0
            self._successes = 0
            self._move("closed", "probes_closed")
            return
        self._open_until = self._clock() + self._open_s
        self._move("open", "probe_succeeded")

    def record_failure(self) -> None:
        """A breaker failure. ``failures`` in a row open the circuit."""
        self.transition = None
        if self._state == "half_open":
            self._probe = False
            self._successes = 0
            self._open_until = self._clock() + self._open_s
            self._move("open", "probe_failed")
            return
        if self._state == "open":
            self._open_until = self._clock() + self._open_s
            return
        self._failures += 1
        if self._failures < self._failure_limit:
            return
        self._failures = 0
        self._successes = 0
        self._open_until = self._clock() + self._open_s
        self._move("open", "failures")

    def abandon(self) -> None:
        """Drop an in-flight probe that recorded neither outcome."""
        self.transition = None
        if self._state == "half_open" and self._probe:
            self._probe = False

    def _move(self, new: State, reason: str) -> None:
        previous = self._state
        self._state = new
        self.transition = Transition(previous, new, reason)
