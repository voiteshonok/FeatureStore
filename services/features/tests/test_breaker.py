"""Circuit breaker transitions with an injectable clock."""

from redis.exceptions import ResponseError

from features.breaker import CircuitBreaker, is_breaker_failure


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _open(breaker: CircuitBreaker) -> None:
    for _ in range(5):
        assert breaker.allow()
        breaker.record_failure()


def test_five_failures_open_and_one_probe_is_in_flight() -> None:
    clock = _Clock()
    breaker = CircuitBreaker(5, 1.0, 3, clock)
    for _ in range(4):
        assert breaker.allow()
        breaker.record_failure()
        assert breaker.state == "closed"
    assert breaker.allow()
    breaker.record_failure()
    assert breaker.state == "open"
    assert breaker.allow() is False
    clock.now += 1
    assert breaker.allow() is True
    assert breaker.state == "half_open"
    assert breaker.allow() is False


def test_three_probes_close_and_a_failed_probe_reopens() -> None:
    clock = _Clock()
    breaker = CircuitBreaker(5, 1.0, 3, clock)
    _open(breaker)
    for _ in range(2):
        clock.now += 1
        assert breaker.allow()
        breaker.record_success()
        assert breaker.state == "open"
    clock.now += 1
    assert breaker.allow()
    breaker.record_success()
    assert breaker.state == "closed"

    _open(breaker)
    clock.now += 1
    assert breaker.allow()
    breaker.record_failure()
    assert breaker.state == "open"
    clock.now += 1
    assert breaker.allow()
    breaker.record_success()
    assert breaker.state == "open"


def test_response_error_is_not_a_breaker_failure() -> None:
    assert is_breaker_failure(ResponseError("WRONGTYPE")) is False
    assert is_breaker_failure(TimeoutError("slow")) is True
