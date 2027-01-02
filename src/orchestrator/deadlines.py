"""Own the deadline scheduler for the lifetime of a recovered store."""

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, timedelta
from functools import partial
from math import isfinite
from pathlib import Path

from apscheduler.schedulers.background import BackgroundScheduler

from .persistence import ExecutionStore


@asynccontextmanager
async def open_with_deadlines(
    path: str | Path,
    clock: Callable[[], int],
    default_timeout_seconds: int = 10800,
    *,
    interval_seconds: float = 1.0,
) -> AsyncGenerator[ExecutionStore]:
    """Recover before starting periodic checks and drain them on exit."""
    if (
        not isfinite(interval_seconds)
        or interval_seconds < timedelta.resolution.total_seconds()
    ):
        raise ValueError("Deadline interval must be at least one microsecond")
    store = await asyncio.to_thread(
        ExecutionStore.open, path, clock, default_timeout_seconds
    )
    scheduler = BackgroundScheduler(timezone=UTC)
    # The thread pool logs job exceptions and keeps the next interval scheduled.
    scheduler.add_job(
        store.expire_due,
        "interval",
        seconds=interval_seconds,
        id="expire_due",
        max_instances=1,
        coalesce=True,
    )
    scheduler.start()
    try:
        yield store
    finally:
        # Keep ownership until shutdown drains, even on repeated cancellation.
        shutdown = asyncio.get_running_loop().run_in_executor(
            None, partial(scheduler.shutdown, wait=True)
        )
        cancellation = None
        while not shutdown.done():
            try:
                await asyncio.shield(shutdown)
            except asyncio.CancelledError as error:
                cancellation = error
        shutdown.result()
        if cancellation is not None:
            raise cancellation
