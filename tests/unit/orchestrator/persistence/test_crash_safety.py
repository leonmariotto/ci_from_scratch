"""Storage-level VAL-012 checks with a writer killed at creation boundaries."""

import multiprocessing
import sqlite3
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import replace
from functools import partial
from multiprocessing.connection import Connection
from pathlib import Path
from threading import Event
from unittest.mock import patch

import pytest

from orchestrator.persistence import (
    ExecutionStore,
    PipelineId,
    initialize_database,
    read_transaction,
    repository,
    store,
    write_transaction,
)
from orchestrator.pipeline import (
    CommandDecision,
    JobResult,
    JobStatus,
    PipelineStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
)

from .helpers import claim_by_id

REVISION = TriggerRevision(
    "http://git.ci.internal/git/project.git",
    "a" * 40,
    "refs/heads/main",
    TriggerKind.PUSH,
)
CHAIN = """timeout: 3600
jobs:
  A: {image: alpine, commands: [], triggers: [push]}
  B: {image: alpine, commands: [], triggers: [push], needs: [A]}
  C: {image: alpine, commands: [], triggers: [push], needs: [B]}
"""
INVALID = CHAIN.replace("needs: [B]", "needs: [missing]")
SKIPPED = CHAIN.replace("[push]", "[]")
SHORT = CHAIN.replace("3600", "1")
CREATED = 1_700_000_000

type Snapshot = dict[str, list[tuple[object, ...]]]


def snapshot(connection: sqlite3.Connection) -> Snapshot:
    """Compare every stored field, including IDs, timestamps and orphan rows."""
    assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    return {
        table: connection.execute(
            f"SELECT * FROM {table} ORDER BY 1, 2"
        ).fetchall()
        for table in (
            "REPOSITORY",
            "PIPELINE",
            "JOB",
            "JOB_DEPENDENCY",
            "RUNNER",
        )
    }


def read_snapshot(path: Path) -> Snapshot:
    with read_transaction(path) as reader:
        return snapshot(reader)


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "orchestrator.db"
    initialize_database(path)
    existing = replace(
        REVISION, repository_url="http://git.ci.internal/git/other.git"
    )
    ExecutionStore(path, lambda: CREATED - 10).create_pipeline(existing, CHAIN)
    return path


def writer(path: Path, source: str, point: str, pipe: Connection) -> None:
    """Instrument only the spawned process. Never release a paused writer."""

    def pause(trace: Snapshot | None = None) -> None:
        pipe.send((point, trace))
        pipe.poll(30)
        raise AssertionError("Parent failed to terminate paused writer")

    if point == "between recoveries":
        writes = 0

        def next_write(path):
            nonlocal writes
            writes += 1
            if writes == 2:
                pause(read_snapshot(path))
            return write_transaction(path)

        with patch.object(store, "write_transaction", next_write):
            ExecutionStore.open(path, lambda: CREATED + 5)
        raise AssertionError("Recovery did not reach a second pipeline")

    class TracedConnection(sqlite3.Connection):
        def execute(self, sql, parameters=(), /):
            if sql == "COMMIT":
                trace = snapshot(self)
                if point == "before commit":
                    pause(trace)
                cursor = super().execute(sql, parameters)
                if point == "after commit":
                    pause(trace)
                return cursor

            cursor = super().execute(sql, parameters)
            if point == "pipeline" and sql.startswith("INSERT INTO PIPELINE "):
                pause(snapshot(self))
            if point == "job" and sql.startswith("INSERT INTO JOB "):
                pause(snapshot(self))
            return cursor

        def executemany(self, sql, parameters, /):
            if point != "edge" or "INSERT INTO JOB_DEPENDENCY" not in sql:
                return super().executemany(sql, parameters)

            def edges():
                # SQLite requests the next binding after executing the first.
                for edge in parameters:
                    yield edge
                    pause(snapshot(self))

            return super().executemany(sql, edges())

    start = store.start_execution

    def after_validation(initial):
        if point == "validation":
            pause()
        return start(initial)

    connect = partial(sqlite3.connect, factory=TracedConnection)
    with (
        patch.object(sqlite3, "connect", connect),
        patch.object(store, "start_execution", after_validation),
    ):
        clock = iter((CREATED, CREATED + 1))
        ExecutionStore(path, clock.__next__).create_pipeline(REVISION, source)
    raise AssertionError(f"Missed pause at {point}")


def interrupt(
    path: Path, source: str, point: str
) -> tuple[Snapshot | None, Snapshot]:
    """Start an independent reader while the child is paused, then kill the child."""
    context = multiprocessing.get_context("spawn")
    receive, send = context.Pipe(duplex=True)
    child = context.Process(target=writer, args=(path, source, point, send))
    started = Event()

    def concurrent_read() -> Snapshot:
        with read_transaction(path) as reader:
            reader.set_trace_callback(lambda _: started.set())
            return snapshot(reader)

    with receive, send, ThreadPoolExecutor(max_workers=1) as pool:
        child.start()
        send.close()
        try:
            assert receive.poll(10), f"Writer did not reach {point}"
            reached, trace = receive.recv()
            assert reached == point
            future = pool.submit(concurrent_read)
            assert started.wait(5)
            # Readers may block on a writer. Give an unblocked reader time to
            # complete its entire snapshot while the writer is still paused.
            wait([future], timeout=1)
        finally:
            child.kill()
            child.join(timeout=5)
            assert child.exitcode is not None and child.exitcode < 0
            child.close()
        return trace, future.result(timeout=6)


def restart(path: Path, monkeypatch: pytest.MonkeyPatch) -> ExecutionStore:
    """Reopen with replay, source loading and validation disabled."""

    def forbidden(*args, **kwargs):
        pytest.fail("Restart must not replay creation or parse source")

    monkeypatch.setattr(ExecutionStore, "create_pipeline", forbidden)
    monkeypatch.setattr(store, "initialize_pipeline", forbidden)
    monkeypatch.setattr(
        "orchestrator.pipeline.initialization.load_pipeline", forbidden
    )
    monkeypatch.setattr(
        "orchestrator.pipeline.initialization.validate_document", forbidden
    )
    return ExecutionStore.open(path, lambda: CREATED + 5)


@pytest.mark.parametrize(
    ("point", "jobs", "edges"),
    [
        ("validation", 0, 0),
        ("pipeline", 0, 0),
        ("job", 1, 0),
        ("edge", 3, 1),
        ("before commit", 3, 2),
    ],
)
def test_precommit_crash(db, point, jobs, edges, monkeypatch):
    baseline = read_snapshot(db)
    trace, observed = interrupt(db, CHAIN, point)
    if point != "validation":
        assert trace is not None
        assert len(trace["PIPELINE"]) == len(baseline["PIPELINE"]) + 1
        assert len(trace["JOB"]) == len(baseline["JOB"]) + jobs
        assert (
            len(trace["JOB_DEPENDENCY"])
            == len(baseline["JOB_DEPENDENCY"]) + edges
        )
    assert observed == baseline
    restart(db, monkeypatch)
    assert read_snapshot(db) == baseline


@pytest.mark.parametrize(
    ("source", "status"),
    [
        (CHAIN, PipelineStatus.QUEUED),
        (INVALID, PipelineStatus.FAILED),
        (SKIPPED, PipelineStatus.FAILED),
        (SHORT, PipelineStatus.TIMED_OUT),
    ],
)
def test_postcommit_crash(db, source, status, monkeypatch):
    baseline = read_snapshot(db)
    trace, observed = interrupt(db, source, "after commit")
    assert trace is not None and observed == trace

    recovered = restart(db, monkeypatch)
    assert read_snapshot(db) == trace
    for table, rows in baseline.items():
        assert trace[table][: len(rows)] == rows
    assert len(trace["REPOSITORY"]) == len(baseline["REPOSITORY"]) + 1
    assert len(trace["PIPELINE"]) == len(baseline["PIPELINE"]) + 1
    pipeline_id = trace["PIPELINE"][-1][0]
    assert isinstance(pipeline_id, int)
    with read_transaction(db) as reader:
        stored = repository.load(reader, PipelineId(pipeline_id))
    state = stored.execution
    assert state.source == source and state.revision == REVISION
    assert state.created_at == CREATED
    assert state.deadline == CREATED + (1 if source == SHORT else 3600)
    assert state.status is status
    new_jobs = trace["JOB"][len(baseline["JOB"]) :]
    new_edges = trace["JOB_DEPENDENCY"][len(baseline["JOB_DEPENDENCY"]) :]
    if source == INVALID:
        assert state.validation_error == "Invalid dependency graph"
        assert state.finished_at == CREATED
        assert not state.jobs and not new_jobs and not new_edges
        return

    assert state.validation_error is None
    assert tuple(stored.job_ids) == ("A", "B", "C")
    a, b, c = stored.job_ids.values()
    assert [row[0] for row in new_jobs] == [a, b, c]
    assert new_edges == [(b, a), (c, b)]
    assert state.jobs["A"].queued_at == (None if source == SKIPPED else CREATED)
    assert state.jobs["B"].queued_at is state.jobs["C"].queued_at is None
    if source == CHAIN:
        assert state.finished_at is None
        assert [job.status for job in state.jobs.values()] == [
            JobStatus.QUEUED,
            JobStatus.PENDING,
            JobStatus.PENDING,
        ]
        runner = RunnerId(7)
        with write_transaction(db) as connection:
            connection.execute(
                "INSERT INTO RUNNER VALUES (?, 'linux', '[]', ?)",
                (runner, CREATED),
            )
        for job_id in (a, b, c):
            ready = [
                job.job_id
                for job in recovered.list_pipeline_jobs(stored.pipeline_id)
                if job.status is JobStatus.QUEUED
            ]
            assert ready == [job_id]
            assert (
                claim_by_id(recovered, job_id, runner).decision
                is CommandDecision.ACCEPTED
            )
            result = recovered.report_result(
                job_id,
                runner,
                JobResult(outcome=JobStatus.SUCCESS, exit_code=0),
                outputs_available=True,
            )
            assert result.decision is CommandDecision.ACCEPTED
        with read_transaction(db) as reader:
            completed = repository.load(reader, stored.pipeline_id)
        assert completed.execution.status is PipelineStatus.SUCCESS
        assert completed.job_ids == stored.job_ids
    elif source == SKIPPED:
        assert state.finished_at == CREATED
        assert all(
            job.status is JobStatus.SKIPPED and job.finished_at == CREATED
            for job in state.jobs.values()
        )
    else:
        assert state.finished_at == CREATED + 1
        assert all(
            job.status is JobStatus.CANCELLED
            and job.error == "pipeline_timeout"
            and job.finished_at == CREATED + 1
            for job in state.jobs.values()
        )


@pytest.mark.parametrize(
    ("source", "event"),
    [
        (
            CHAIN,
            """INSERT ON JOB_DEPENDENCY WHEN (
                SELECT count(*) FROM JOB_DEPENDENCY d
                JOIN JOB j ON j.id = d.job_id
                WHERE j.pipeline_id = (SELECT pipeline_id FROM JOB WHERE id = NEW.job_id)
            ) = 1""",
        ),
        (
            SHORT,
            "UPDATE ON JOB WHEN NEW.name = 'B' AND NEW.error = 'pipeline_timeout'",
        ),
    ],
)
def test_write_failure_preserves_existing_execution(
    db, source, event, monkeypatch
):
    baseline = read_snapshot(db)
    with write_transaction(db) as connection:
        connection.execute(f"""CREATE TRIGGER fail_write BEFORE {event}
            BEGIN SELECT RAISE(ABORT, 'injected failure'); END""")
    clock = iter((CREATED, CREATED + 1))
    with pytest.raises(sqlite3.IntegrityError, match="injected failure"):
        ExecutionStore(db, clock.__next__).create_pipeline(REVISION, source)
    assert read_snapshot(db) == baseline
    with write_transaction(db) as connection:
        connection.execute("DROP TRIGGER fail_write")
    restart(db, monkeypatch)
    assert read_snapshot(db) == baseline


def test_kill_between_recovery_transactions(tmp_path, monkeypatch):
    path = tmp_path / "orchestrator.db"
    initial = ExecutionStore.open(path, lambda: CREATED)
    first = initial.create_pipeline(REVISION, SHORT)
    second = initial.create_pipeline(REVISION, SHORT)
    live = initial.create_pipeline(REVISION, CHAIN)
    runner = RunnerId(1)
    with write_transaction(path) as connection:
        connection.execute(
            "INSERT INTO RUNNER VALUES (?, 'linux', '[]', ?)", (runner, CREATED)
        )
    claimed = claim_by_id(initial, live.job_ids["A"], runner).stored

    trace, observed = interrupt(path, "", "between recoveries")
    assert trace == observed == read_snapshot(path)
    with read_transaction(path) as reader:
        finished = repository.load(reader, first.pipeline_id)
        assert finished.execution.status is PipelineStatus.TIMED_OUT
        assert repository.load(reader, second.pipeline_id) == second
        assert repository.load(reader, live.pipeline_id) == claimed

    recovered = restart(path, monkeypatch)
    with read_transaction(path) as reader:
        assert repository.load(reader, first.pipeline_id) == finished
        assert (
            repository.load(reader, second.pipeline_id).execution.status
            is PipelineStatus.TIMED_OUT
        )
        assert repository.load(reader, live.pipeline_id) == claimed

    baseline = read_snapshot(path)
    for _ in range(2):
        recovered = ExecutionStore.open(path, lambda: CREATED + 5)
        assert (
            claim_by_id(recovered, live.job_ids["A"], runner).decision
            is CommandDecision.STATE_CONFLICT
        )
        assert read_snapshot(path) == baseline
