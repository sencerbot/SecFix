"""Small retry helper with exponential backoff.

Used for transient operations (for example a database that is briefly
unavailable). Callers decide what is retryable; this helper only owns timing.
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
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")
    delay = initial_backoff_seconds
    last_exc: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - re-raised after final attempt
            last_exc = exc
            if attempt == max_attempts:
                break
            if delay:
                sleep(delay)
            delay *= backoff_multiplier
    assert last_exc is not None
    raise last_exc
