"""Small retry helper with configurable exponential backoff.

This utility deliberately does not decide which operations are safe to retry.
Callers should supply retry_on for the exception classes that represent
transient failures. By default, all exceptions retain the historical behaviour.
"""

from __future__ import annotations

import time
from collections.abc import Callable


def retry_call[T](
    fn: Callable[[], T],
    *,
    max_attempts: int = 3,
    initial_backoff_seconds: float = 0.1,
    backoff_multiplier: float = 2.0,
    retry_on: tuple[type[Exception], ...] = (Exception,),
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Run fn with bounded retries and exponential delays.

    A non-retryable exception is raised immediately. Injecting sleep makes
    timing deterministic in unit tests and avoids real delays in test suites.
    """
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")
    if initial_backoff_seconds < 0:
        raise ValueError("initial_backoff_seconds must be >= 0")
    if backoff_multiplier < 1:
        raise ValueError("backoff_multiplier must be >= 1")
    if not retry_on:
        raise ValueError("retry_on must contain at least one exception type")

    delay = initial_backoff_seconds
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - filter using the caller's retry policy
            if not isinstance(exc, retry_on) or attempt == max_attempts:
                raise
            if delay:
                sleep(delay)
            delay *= backoff_multiplier

    # The loop returns a value or raises; this is only a defensive type-checking guard.
    raise RuntimeError("retry loop exited unexpectedly")
