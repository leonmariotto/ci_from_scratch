"""Deadline enforcement independent of polling and status reads."""

import asyncio
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC
from pathlib import Path
from threading import Event, get_ident

import pytest
from apscheduler.schedulers.background import BackgroundScheduler

from orchestrator.deadlines import open_with_deadlines
from orchestrator.persistence import (
    ExecutionStore,
    RunnerRegistration,
    read_transaction,
    repository,
    write_transaction,
)
from orchestrator.pipeline import (
    JobStatus,
    PipelineStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
)

REVISION = TriggerRevision(
    "http://git/git/project.git", "a" * 40, "refs/heads/main", TriggerKind.PUSH
)
RUNNER = RunnerId(1)
UNMATCHED = """timeout: 5
jobs:
  hw: {image: alpine, commands: [], triggers: [push], tags: [gpu]}
"""
GRAPH = """jobs:
  build: {image: alpine, commands: [], triggers: [push], timeout: 5}
  test: {image: alpine, commands: [], triggers: [push], needs: [build]}
"""


@pytest.fixture
def store(tmp_path: Path) -> ExecutionStore:
    db = ExecutionStore.open(tmp_path / "db", lambda: 100)
    db.register_runner(RunnerRegistration(RUNNER, "runner", ()))
    return db


def sweep(store: ExecutionStore, now: int) -> None:
    replace(store, clock=iter([now]).__next__).expire_due()


def test_idle_deadlines_at_one_cutoff(store):
    unmatched = store.create_pipeline(REVISION, UNMATCHED)
    lost = store.create_pipeline(REVISION, GRAPH)
    tied = store.create_pipeline(REVISION, "timeout: 5\n" + GRAPH)
    for run in (lost, tied):
        spec = store.claim_next(RUNNER)
        assert spec is not None and spec.pipeline_id == run.pipeline_id

    sweep(store, 104)
    with read_transaction(store.path) as connection:
        assert repository.load(connection, unmatched.pipeline_id) == unmatched
        for run in (lost, tied):
            state = repository.load(connection, run.pipeline_id).execution
            assert state.jobs["build"].status is JobStatus.RUNNING

    sweep(store, 105)
    with read_transaction(store.path) as connection:
        finished = tuple(
            repository.load(connection, run.pipeline_id)
            for run in (unmatched, lost, tied)
        )
    queued, job_due, both_due = (run.execution for run in finished)
    assert queued.status is PipelineStatus.TIMED_OUT
    assert queued.jobs["hw"].status is JobStatus.CANCELLED
    assert queued.jobs["hw"].error == "pipeline_timeout"
    assert job_due.status is PipelineStatus.FAILED
    assert job_due.jobs["build"].status is JobStatus.TIMED_OUT
    assert job_due.jobs["test"].status is JobStatus.SKIPPED
    assert both_due.status is PipelineStatus.TIMED_OUT
    assert both_due.jobs["build"].status is JobStatus.TIMED_OUT
    assert both_due.jobs["test"].status is JobStatus.CANCELLED
    assert all(run.execution.finished_at == 105 for run in finished)

    sweep(store, 110)
    with read_transaction(store.path) as connection:
        for run in finished:
            assert repository.load(connection, run.pipeline_id) == run


def test_failed_sweep_rolls_back_and_retries(store):
    first, second = (
        store.create_pipeline(REVISION, UNMATCHED) for _ in range(2)
    )
    with write_transaction(store.path) as connection:
        connection.execute("""CREATE TRIGGER fail_second BEFORE UPDATE ON PIPELINE
            WHEN OLD.id = 2 BEGIN SELECT RAISE(ABORT, 'second pipeline'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="second pipeline"):
        sweep(store, 106)
    with write_transaction(store.path) as connection:
        for run in (first, second):
            assert repository.load(connection, run.pipeline_id) == run
        connection.execute("DROP TRIGGER fail_second")
    sweep(store, 107)
    with read_transaction(store.path) as connection:
        for run in (first, second):
            state = repository.load(connection, run.pipeline_id).execution
            assert state.status is PipelineStatus.TIMED_OUT


@pytest.mark.parametrize("interval", [0, -1, float("nan"), float("inf")])
def test_invalid_interval(tmp_path, interval):
    async def run():
        async with open_with_deadlines(
            tmp_path / "db", lambda: 100, interval_seconds=interval
        ):
            pytest.fail("invalid interval started the worker")

    with pytest.raises(ValueError, match="interval"):
        asyncio.run(run())


def test_recovery_failure_prevents_start(tmp_path, monkeypatch):
    def fail(_store):
        raise sqlite3.DatabaseError("recovery failed")

    monkeypatch.setattr(ExecutionStore, "recover", fail)
    monkeypatch.setattr(
        BackgroundScheduler, "start", lambda _: pytest.fail("started")
    )

    async def run():
        async with open_with_deadlines(tmp_path / "db", lambda: 100):
            pytest.fail("store opened")

    with pytest.raises(sqlite3.DatabaseError, match="recovery failed"):
        asyncio.run(run())


def test_periodic_retry_without_traffic(store, monkeypatch, caplog):
    queued = store.create_pipeline(REVISION, UNMATCHED)
    original = ExecutionStore.expire_due
    done = Event()
    main_thread = get_ident()
    attempts = 0

    def tick(db):
        nonlocal attempts
        assert get_ident() != main_thread
        attempts += 1
        if attempts == 1:
            raise sqlite3.OperationalError("temporary sweep failure")
        original(db)
        done.set()

    monkeypatch.setattr(ExecutionStore, "expire_due", tick)
    # Recovery observes the live pipeline. Only a later tick sees its deadline.
    times = iter([104])

    async def run():
        async with open_with_deadlines(
            store.path, lambda: next(times, 105), interval_seconds=0.02
        ):
            assert await asyncio.to_thread(done.wait, 5)

    asyncio.run(run())
    assert "temporary sweep failure" in caplog.text
    with read_transaction(store.path) as connection:
        assert (
            repository.load(connection, queued.pipeline_id).execution.status
            is PipelineStatus.TIMED_OUT
        )


def test_cancellation_drains_active_tick(store, monkeypatch):
    started, stopping, release, completed = Event(), Event(), Event(), Event()
    shutdown = BackgroundScheduler.shutdown

    def tick(_store):
        started.set()
        if release.wait(5):
            completed.set()

    def stop(scheduler, *, wait):
        assert wait
        stopping.set()
        shutdown(scheduler, wait=wait)

    monkeypatch.setattr(ExecutionStore, "expire_due", tick)
    monkeypatch.setattr(BackgroundScheduler, "shutdown", stop)

    async def serve():
        async with open_with_deadlines(
            store.path, lambda: 100, interval_seconds=0.02
        ):
            await asyncio.Event().wait()

    async def run():
        task = asyncio.create_task(serve())
        try:
            assert await asyncio.to_thread(started.wait, 5)
            task.cancel()
            assert await asyncio.to_thread(stopping.wait, 5)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        assert completed.is_set()

    asyncio.run(run())


def test_cancellation_while_shutdown_is_queued(store, monkeypatch):
    scheduler = BackgroundScheduler(timezone=UTC)
    monkeypatch.setattr(
        "orchestrator.deadlines.BackgroundScheduler", lambda **_: scheduler
    )
    release = Event()

    async def run():
        pool = ThreadPoolExecutor(max_workers=1)
        loop = asyncio.get_running_loop()
        loop.set_default_executor(pool)
        queued = asyncio.Event()
        submit = pool.submit

        def track_submission(*args, **kwargs):
            future = submit(*args, **kwargs)
            queued.set()
            return future

        async def serve():
            async with open_with_deadlines(store.path, lambda: 100):
                # Occupy the only worker before submitting shutdown.
                submit(release.wait, 5)
                monkeypatch.setattr(pool, "submit", track_submission)

        owner = asyncio.create_task(serve())
        try:
            await asyncio.wait_for(queued.wait(), 5)
            for _ in range(2):
                owner.cancel()
                # Let the owner handle cancellation while shutdown cannot run.
                handled = asyncio.Event()
                loop.call_soon(handled.set)
                await handled.wait()
                assert not owner.done()
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(owner, 5)
        assert not scheduler.running

    try:
        asyncio.run(run())
    finally:
        if scheduler.running:
            scheduler.shutdown(wait=True)
