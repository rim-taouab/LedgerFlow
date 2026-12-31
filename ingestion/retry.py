"""Bounded exponential backoff for transient errors.

If the retries run out, the exception propagates so the caller can stop WITHOUT
committing offsets — at-least-once means a crash is safe, a wrong commit is not.
"""

from __future__ import annotations

import time
from collections.abc import Callable


class RetryExhausted(Exception):
    """All retry attempts failed; the last error is chained as __cause__."""


def with_retry[T](
    fn: Callable[[], T],
    *,
    attempts: int = 5,
    base_delay: float = 0.1,
    max_delay: float = 5.0,
    exceptions: tuple[type[Exception], ...] = (Exception,),
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call `fn`, retrying on `exceptions` with exponential backoff.

    Delays are base_delay, 2*base_delay, 4*base_delay, ... capped at max_delay.
    Raises RetryExhausted (from the last error) when `attempts` are used up.
    """
    if attempts < 1:
        raise ValueError("attempts must be >= 1")

    last_exc: Exception | None = None
    for attempt in range(attempts):
        try:
            return fn()
        except exceptions as exc:  # noqa: BLE001 (caller chooses the set)
            last_exc = exc
            if attempt == attempts - 1:
                break
            delay = min(base_delay * (2**attempt), max_delay)
            sleep(delay)
    raise RetryExhausted(f"failed after {attempts} attempts") from last_exc
