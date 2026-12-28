"""Creation includes validation time, lock contention and the final expiry check."""

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from orchestrator.persistence import (
    ExecutionStore,
    initialize_database,
    read_transaction,
    repository,
    store,
    write_transaction,
)
from orchestrator.pipeline import (
    JobStatus,
    PipelineStatus,
    TriggerKind,
    TriggerRevision,
    advance_time,
)

REVISION = TriggerRevision(
    "http://git.ci.internal/git/project.git",
    "a" * 40,
    "refs/heads/main",
    TriggerKind.PUSH,
)
SOURCE = """timeout: 10
jobs:
  ready: {image: alpine, commands: [], triggers: [push]}
  waiting: {image: alpine, commands: [], triggers: [push], needs: [ready]}
  excluded: {image: alpine, commands: [], triggers: []}
  skipped: {image: alpine, commands: [], triggers: [push], needs: [excluded]}
"""


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "orchestrator.db"
    initialize_database(path)
    return path


def assert_empty(path: Path) -> None:
    with read_transaction(path) as reader:
        for table in ("REPOSITORY", "PIPELINE", "JOB", "JOB_DEPENDENCY"):
            assert reader.execute(f"SELECT * FROM {table}").fetchall() == []


@pytest.mark.parametrize("now", [109, 110, 117])
def test_first_visible_state(db, now):
    def timestamps():
        yield 100
        # The last clock sample is inside the uncommitted write transaction.
        assert_empty(db)
        yield now

    clock = Mock(side_effect=timestamps())
    stored = ExecutionStore(db, clock).create_pipeline(REVISION, SOURCE)
    assert clock.call_count == 2
    with read_transaction(db) as reader:
        assert repository.load(reader, stored.pipeline_id) == stored
        assert reader.execute(
            "SELECT COUNT(*) FROM JOB_DEPENDENCY"
        ).fetchone() == (2,)
    state = stored.execution
    assert (state.created_at, state.timeout_seconds, state.deadline) == (
        100,
        10,
        110,
    )
    assert state.jobs["ready"].queued_at == 100
    assert state.jobs["waiting"].queued_at is None
    for name in ("excluded", "skipped"):
        job = state.jobs[name]
        assert job.status is JobStatus.SKIPPED
        assert job.finished_at == 100
        assert job.error is None
    if now < 110:
        assert state.status is PipelineStatus.QUEUED
        assert state.finished_at is None
        assert state.jobs["ready"].status is JobStatus.QUEUED
        assert state.jobs["waiting"].status is JobStatus.PENDING
    else:
        assert state.status is PipelineStatus.TIMED_OUT
        assert state.finished_at == now
        for name in ("ready", "waiting"):
            job = state.jobs[name]
            assert job.status is JobStatus.CANCELLED
            assert job.error == "pipeline_timeout"
            assert job.finished_at == now


@pytest.mark.parametrize(
    "source",
    [
        "jobs: [",
        "timeout: 0\njobs: {}",
        SOURCE.replace("needs: [ready]", "needs: [missing]"),
        SOURCE.replace("[push]", "[]"),
    ],
)
def test_expiry_preserves_initial_failure(db, source):
    stored = ExecutionStore(
        db, Mock(side_effect=[100, 200]), default_timeout_seconds=20
    ).create_pipeline(REVISION, source)
    with read_transaction(db) as reader:
        assert repository.load(reader, stored.pipeline_id) == stored
        edges = reader.execute(
            "SELECT COUNT(*) FROM JOB_DEPENDENCY"
        ).fetchone()[0]
    state = stored.execution
    assert state.status is PipelineStatus.FAILED
    assert state.created_at == state.finished_at == 100
    assert state.deadline == (110 if source.startswith("timeout: 10") else 120)
    if source == SOURCE.replace("[push]", "[]"):
        assert state.validation_error is None
        assert edges == 2 and len(state.jobs) == 4
        assert all(
            job.status is JobStatus.SKIPPED and job.finished_at == 100
            for job in state.jobs.values()
        )
    else:
        assert state.validation_error
        assert not state.jobs and edges == 0


def test_default_timeout(db):
    stored = ExecutionStore(db, lambda: 10).create_pipeline(
        REVISION, SOURCE.removeprefix("timeout: 10\n")
    )
    assert stored.execution.deadline == 10810


@pytest.mark.parametrize("invalid", [0, 2**32, True])
def test_invalid_default_rejected_even_with_override(db, invalid):
    with pytest.raises(ValidationError):
        ExecutionStore(db, lambda: 10, invalid).create_pipeline(
            REVISION, SOURCE
        )
    assert_empty(db)


def test_validation_consumes_timeout_outside_transaction(db, monkeypatch):
    now = 100
    initialize = store.initialize_pipeline

    def slow_initialization(*args, **kwargs):
        nonlocal now
        with write_transaction(db):
            now = 115
            return initialize(*args, **kwargs)

    monkeypatch.setattr(store, "initialize_pipeline", slow_initialization)
    state = (
        ExecutionStore(db, lambda: now)
        .create_pipeline(REVISION, SOURCE)
        .execution
    )
    assert state.status is PipelineStatus.TIMED_OUT
    assert (state.created_at, state.deadline, state.finished_at) == (
        100,
        110,
        115,
    )


def test_writer_contention_consumes_timeout(db, monkeypatch):
    now = 100
    attempting_write = Event()
    connect = sqlite3.connect

    def traced_connect(*args, **kwargs):
        connection = connect(*args, **kwargs)

        def trace(statement):
            if statement == "BEGIN IMMEDIATE":
                attempting_write.set()

        connection.set_trace_callback(trace)
        return connection

    with ThreadPoolExecutor(max_workers=1) as pool:
        with write_transaction(db):
            monkeypatch.setattr(sqlite3, "connect", traced_connect)
            future = pool.submit(
                ExecutionStore(db, lambda: now).create_pipeline,
                REVISION,
                SOURCE,
            )
            assert attempting_write.wait(timeout=3)
            assert not future.done()
            now = 110
        stored = future.result(timeout=5)
    assert stored.execution.status is PipelineStatus.TIMED_OUT
    assert stored.execution.finished_at == stored.execution.deadline == 110
    with read_transaction(db) as reader:
        assert repository.load(reader, stored.pipeline_id) == stored


def test_racing_duplicate_triggers_are_independent(db):
    barrier = Barrier(2, timeout=5)

    def timestamps():
        barrier.wait()
        yield 100
        yield 100

    def create():
        clock = Mock(side_effect=timestamps())
        return ExecutionStore(db, clock).create_pipeline(REVISION, SOURCE)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(create) for _ in range(2)]
        first, second = [future.result(timeout=10) for future in futures]

    assert first.pipeline_id != second.pipeline_id
    assert set(first.job_ids.values()).isdisjoint(second.job_ids.values())
    with write_transaction(db) as connection:
        assert connection.execute(
            "SELECT COUNT(*) FROM REPOSITORY"
        ).fetchone() == (1,)
        assert connection.execute(
            "SELECT COUNT(*) FROM JOB_DEPENDENCY"
        ).fetchone() == (4,)
        assert repository.load(connection, first.pipeline_id) == first
        expired = repository.save_changes(
            connection, first, advance_time(first.execution, now=110)
        )
    with read_transaction(db) as reader:
        assert repository.load(reader, first.pipeline_id) == expired
        assert repository.load(reader, second.pipeline_id) == second


@pytest.mark.parametrize("table", ["JOB", "PIPELINE"])
def test_failed_final_update_rolls_back_creation(db, table):
    with write_transaction(db) as connection:
        connection.execute(f"""CREATE TRIGGER ignore_update BEFORE UPDATE ON {table}
                               BEGIN SELECT RAISE(IGNORE); END""")
    with pytest.raises(repository.CorruptExecutionError):
        ExecutionStore(db, Mock(side_effect=[100, 110])).create_pipeline(
            REVISION, SOURCE
        )
    assert_empty(db)


def test_unchanged_snapshot_needs_no_updates(db):
    stored = ExecutionStore(db, lambda: 100).create_pipeline(REVISION, SOURCE)
    with write_transaction(db) as connection:
        saved = repository.save_changes(
            connection, stored, replace(stored.execution)
        )
        assert saved == stored
        assert connection.total_changes == 0


def test_save_requires_active_transaction(db):
    stored = ExecutionStore(db, lambda: 100).create_pipeline(REVISION, SOURCE)
    with pytest.raises(sqlite3.ProgrammingError, match="Save requires"):
        with write_transaction(db) as connection:
            connection.execute("ROLLBACK")
            repository.save_changes(connection, stored, stored.execution)
