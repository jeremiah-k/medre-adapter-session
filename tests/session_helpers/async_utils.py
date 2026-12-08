"""Condition-based waiting; no fixed sleeps."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable


async def wait_until(
    condition: Callable[[], object],
    timeout: float = 5.0,
    interval: float = 0.02,
) -> None:
    """Poll *condition* until truthy; raise AssertionError when it never is."""
    deadline = time.monotonic() + timeout
    while True:
        result = condition()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError("condition was not met before the timeout")
        await asyncio.sleep(min(interval, remaining))
