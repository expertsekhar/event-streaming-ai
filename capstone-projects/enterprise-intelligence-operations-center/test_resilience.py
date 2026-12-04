import pytest

from resilience import (
    Bulkhead, BulkheadFullError, CircuitBreaker, CircuitOpenError,
    CircuitState, RetryPolicy, TokenBucket, retry_call,
)


def test_retry_uses_exponential_backoff_and_eventually_succeeds():
    calls, delays = [], []
    def op():
        calls.append(1)
        if len(calls) < 3:
            raise TimeoutError()
        return "ok"
    result = retry_call(op, RetryPolicy(3, .1, 1, 0), sleep=delays.append)
    assert result == "ok"
    assert len(calls) == 3
    assert delays == [.1, .2]


def test_retry_does_not_retry_non_transient_error():
    calls = []
    with pytest.raises(ValueError):
        retry_call(lambda: (calls.append(1), (_ for _ in ()).throw(ValueError()))[1],
                   retryable=lambda exc: isinstance(exc, TimeoutError))
    assert len(calls) == 1


def test_circuit_opens_then_allows_one_half_open_probe():
    now = [10.0]
    breaker = CircuitBreaker(2, 5, clock=lambda: now[0])
    for _ in range(2):
        with pytest.raises(TimeoutError):
            breaker.call(lambda: (_ for _ in ()).throw(TimeoutError()))
    assert breaker.state == CircuitState.OPEN
    with pytest.raises(CircuitOpenError):
        breaker.call(lambda: "not called")
    now[0] += 5
    assert breaker.state == CircuitState.HALF_OPEN
    assert breaker.call(lambda: "recovered") == "recovered"
    assert breaker.state == CircuitState.CLOSED


def test_half_open_failure_reopens_breaker():
    now = [0.0]
    breaker = CircuitBreaker(1, 2, clock=lambda: now[0])
    with pytest.raises(TimeoutError):
        breaker.call(lambda: (_ for _ in ()).throw(TimeoutError()))
    now[0] = 2
    with pytest.raises(TimeoutError):
        breaker.call(lambda: (_ for _ in ()).throw(TimeoutError()))
    assert breaker.state == CircuitState.OPEN


def test_bulkhead_rejects_excess_concurrency():
    bulkhead = Bulkhead(1)
    with bulkhead.acquire():
        with pytest.raises(BulkheadFullError):
            with bulkhead.acquire():
                pass
    with bulkhead.acquire():
        pass


def test_token_bucket_refills_over_time():
    now = [0.0]
    bucket = TokenBucket(2, 2, clock=lambda: now[0])
    assert bucket.allow()
    assert bucket.allow()
    assert not bucket.allow()
    now[0] += .5
    assert bucket.allow()
    assert not bucket.allow()
