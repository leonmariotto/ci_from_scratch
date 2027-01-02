"""Startup reconciliation uses only the last committed SQLite state."""

import sqlite3
from pathlib import Path
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from orchestrator.persistence import (
    ExecutionStore,
    StoredExecution,
    read_transaction,
    repository,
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
    "http://git/git/project.git", "a" * 40, "refs/heads/main", TriggerKind.PUSH
)
SINGLE = """timeout: 30
jobs:
  A: {image: alpine, commands: [], triggers: [push], timeout: 5}
"""
CHAIN = (
    SINGLE
    + """  B: {image: alpine, commands: [], triggers: [push], needs: [A]}
  C: {image: alpine, commands: [], triggers: [push], needs: [B]}
"""
)
PARALLEL = (
    CHAIN
    + """  D: {image: alpine, commands: [], triggers: [push]}
"""
)
RUNNER = RunnerId(1)
SUCCESS = JobResult(outcome=JobStatus.SUCCESS, exit_code=0)


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "orchestrator.db"
    ExecutionStore.open(path, lambda: 100)
    with write_transaction(path) as connection:
        connection.execute(
            "INSERT INTO RUNNER VALUES (?, 'linux', '[]', 100)", (RUNNER,)
        )
    return path


def load(path: Path, run: StoredExecution) -> StoredExecution:
    # Observe startup itself without a status query applying any transitions.
    with read_transaction(path) as connection:
        return repository.load(connection, run.pipeline_id)


@pytest.mark.parametrize("now", [104, 105, 109, 130, 140])
def test_recovery_checks_pipeline_before_overdue_claims(db, now):
    store = ExecutionStore(db, lambda: 100)
    run = store.create_pipeline(REVISION, PARALLEL)
    claimed = claim_by_id(store, run.job_ids["A"], RUNNER).stored
    clock = Mock(side_effect=[now])
    ExecutionStore.open(db, clock)
    clock.assert_called_once_with()
    recovered = load(db, run)
    state = recovered.execution
    assert state.deadline == 130
    assert state.jobs["A"].assignment == claimed.execution.jobs["A"].assignment
    assert not state.jobs["A"].result_received
    if now < 105:
        assert recovered == claimed
        return
    assert state.jobs["A"].status is JobStatus.TIMED_OUT
    assert state.jobs["A"].finished_at == now
    if now >= 130:
        assert state.status is PipelineStatus.TIMED_OUT
        assert state.finished_at == now
        for name in "BCD":
            job = state.jobs[name]
            assert job.status is JobStatus.CANCELLED
            assert job.error == "pipeline_timeout" and job.finished_at == now
    else:
        assert state.status is PipelineStatus.RUNNING
        assert state.finished_at is None
        for name in "BC":
            assert state.jobs[name].status is JobStatus.SKIPPED
            assert state.jobs[name].finished_at == now
        assert state.jobs["D"] == run.execution.jobs["D"]


def test_recovery_preserves_live_and_accepted_assignments(db):
    store = ExecutionStore(db, lambda: 100)
    run = store.create_pipeline(REVISION, PARALLEL)
    for name in "AD":
        claim_by_id(store, run.job_ids[name], RUNNER)
    accepted = store.report_result(
        run.job_ids["A"], RUNNER, SUCCESS, outputs_available=True
    ).stored
    restarted = ExecutionStore.open(db, lambda: 110)
    assert load(db, run) == accepted
    assert (
        claim_by_id(restarted, run.job_ids["D"], RUNNER).decision
        is CommandDecision.STATE_CONFLICT
    )
    retry = restarted.report_result(
        run.job_ids["A"], RUNNER, SUCCESS, outputs_available=False
    )
    assert retry.decision is CommandDecision.IDENTICAL_RETRY
    assert load(db, run) == accepted


def test_release_pending_work_and_restore_fifo_order(db):
    store = ExecutionStore(db, lambda: 100)
    run = store.create_pipeline(REVISION, PARALLEL)
    claim_by_id(store, run.job_ids["A"], RUNNER)
    accepted = store.report_result(
        run.job_ids["A"], RUNNER, SUCCESS, outputs_available=True
    ).stored
    # Seed a ready but unreleased job to exercise reconciliation without expiry.
    with write_transaction(db) as connection:
        connection.execute(
            "UPDATE JOB SET status = 'Pending', queued_at = NULL WHERE id = ?",
            (run.job_ids["B"],),
        )
    other = ExecutionStore(db, lambda: 110).create_pipeline(REVISION, SINGLE)
    clock = Mock(side_effect=[110, 111])
    ExecutionStore.open(db, clock)
    assert clock.call_count == 2
    state = load(db, run).execution
    assert state.jobs["A"] == accepted.execution.jobs["A"]
    assert state.jobs["B"].status is JobStatus.QUEUED
    assert state.jobs["B"].queued_at == 110
    assert state.jobs["C"].status is JobStatus.PENDING
    assert load(db, other) == other
    with read_transaction(db) as reader:
        assert reader.execute(
            "SELECT id, queued_at FROM JOB WHERE status = 'Queued' ORDER BY queued_at, id"
        ).fetchall() == [
            (run.job_ids["D"], 100),
            (run.job_ids["B"], 110),
            (other.job_ids["A"], 110),
        ]


def test_recompute_outcome_without_expiry_and_leave_terminal_rows_untouched(db):
    store = ExecutionStore(db, lambda: 100)
    run = store.create_pipeline(REVISION, SINGLE)
    claim_by_id(store, run.job_ids["A"], RUNNER)
    accepted = store.report_result(
        run.job_ids["A"], RUNNER, SUCCESS, outputs_available=True
    ).stored
    invalid = store.create_pipeline(REVISION, "jobs: {}")
    with write_transaction(db) as connection:
        connection.execute(
            "UPDATE PIPELINE SET status = 'Running', finished_at = NULL WHERE id = ?",
            (run.pipeline_id,),
        )
    ExecutionStore.open(db, lambda: 102)
    recovered = load(db, run)
    assert recovered.execution.status is PipelineStatus.SUCCESS
    assert recovered.execution.finished_at == 102
    assert recovered.execution.jobs == accepted.execution.jobs
    clock = Mock(return_value=200)
    ExecutionStore.open(db, clock)
    clock.assert_not_called()
    assert load(db, run) == recovered
    assert load(db, invalid) == invalid


def test_initialization_failure_prevents_recovery(db):
    with write_transaction(db) as connection:
        connection.execute("PRAGMA user_version = 999")
    clock = Mock(return_value=100)
    with pytest.raises(sqlite3.DatabaseError, match="Incompatible"):
        ExecutionStore.open(db, clock)
    clock.assert_not_called()


def test_corrupt_active_execution_aborts_startup_without_exposing_config(
    db, caplog
):
    run = ExecutionStore(db, lambda: 100).create_pipeline(REVISION, SINGLE)
    with write_transaction(db) as connection:
        connection.execute(
            "UPDATE JOB SET config_json = ? WHERE id = ?",
            ("SECRET=sentinel", run.job_ids["A"]),
        )
    with pytest.raises(repository.CorruptExecutionError) as error:
        ExecutionStore.open(db, lambda: 101)
    assert "sentinel" not in str(error.value)
    assert "sentinel" not in caplog.text


@pytest.mark.parametrize("timeout", [0, -1, 2**32, True, 1.0, "10800", None])
def test_invalid_default_prevents_database_creation(tmp_path, timeout):
    path = tmp_path / "orchestrator.db"
    with pytest.raises(ValidationError):
        ExecutionStore.open(path, lambda: 100, default_timeout_seconds=timeout)
    assert not path.exists()


@pytest.mark.parametrize("timeout", [1, 2**32 - 1])
def test_startup_accepts_default_timeout_boundaries(tmp_path, timeout):
    store = ExecutionStore.open(
        tmp_path / "orchestrator.db",
        lambda: 100,
        default_timeout_seconds=timeout,
    )
    run = store.create_pipeline(REVISION, SINGLE.removeprefix("timeout: 30\n"))
    assert run.execution.deadline == 100 + timeout


def test_invalid_default_prevents_recovery_of_overdue_pipeline(db):
    run = ExecutionStore(db, lambda: 100).create_pipeline(REVISION, SINGLE)
    clock = Mock(return_value=200)
    with pytest.raises(ValidationError):
        ExecutionStore.open(db, clock, default_timeout_seconds=2**32)
    clock.assert_not_called()
    assert load(db, run) == run
