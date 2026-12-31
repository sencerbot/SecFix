"""Tests for bounded exponential retry behaviour."""

import pytest

from metaflow.core.retry import retry_call


def test_retry_call_retries_transient_failures_and_returns_value() -> None:
    attempts = 0
    delays: list[float] = []

    def flaky_operation() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise TimeoutError("temporary timeout")
        return "ok"

    result = retry_call(
        flaky_operation,
        max_attempts=4,
        initial_backoff_seconds=0.25,
        backoff_multiplier=2,
        retry_on=(TimeoutError,),
        sleep=delays.append,
    )

    assert result == "ok"
    assert attempts == 3
    assert delays == [0.25, 0.5]


def test_retry_call_does_not_retry_non_retryable_exception() -> None:
    attempts = 0

    def invalid_operation() -> None:
        nonlocal attempts
        attempts += 1
        raise ValueError("bad input")

    with pytest.raises(ValueError, match="bad input"):
        retry_call(
            invalid_operation,
            max_attempts=5,
            retry_on=(TimeoutError,),
            sleep=lambda _: None,
        )

    assert attempts == 1


def test_retry_call_validates_backoff_settings() -> None:
    with pytest.raises(ValueError, match="initial_backoff_seconds"):
        retry_call(lambda: None, initial_backoff_seconds=-1)
    with pytest.raises(ValueError, match="backoff_multiplier"):
        retry_call(lambda: None, backoff_multiplier=0.5)
    with pytest.raises(ValueError, match="retry_on"):
        retry_call(lambda: None, retry_on=())
