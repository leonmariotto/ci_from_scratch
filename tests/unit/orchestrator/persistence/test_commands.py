"""Lifecycle commands commit one whole execution before returning a decision."""

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier

import pytest

from orchestrator.persistence import (
    ExecutionStore,
    JobId,
    JobNotFoundError,
    PipelineId,
    PipelineNotFoundError,
    StoredExecution,
    initialize_database,
    read_transaction,
    repository,
    write_transaction,
)
from orchestrator.pipeline import CommandDecision as Decision
from orchestrator.pipeline import (
    FailureReason,
    JobAssignment,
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
GRAPH = (
    SINGLE
    + """  B: {image: alpine, commands: [], triggers: [push], needs: [A]}
  C: {image: alpine, commands: [], triggers: [push], needs: [B]}
  D: {image: alpine, commands: [], triggers: [push]}
"""
)
RUNNER = RunnerId(1)
OTHER = RunnerId(2)
SUCCESS = JobResult(outcome=JobStatus.SUCCESS, exit_code=0)
FAILURE = JobResult(
    outcome=JobStatus.FAILED,
    failure_reason=FailureReason.EXECUTOR_FAILED,
    exit_code=3,
    error="command failed",
)
TIMEOUT = JobResult(outcome=JobStatus.TIMED_OUT)


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "orchestrator.db"
    initialize_database(path)
    with write_transaction(path) as connection:
        connection.executemany(
            "INSERT INTO RUNNER VALUES (?, ?, '[]', 100)",
            [(RUNNER, "one"), (OTHER, "two")],
        )
    return path


def create(db: Path, source: str = GRAPH) -> StoredExecution:
    return ExecutionStore(db, lambda: 100).create_pipeline(REVISION, source)


def at(db: Path, now: int) -> ExecutionStore:
    """A second sample within one command fails the test."""
    return ExecutionStore(db, iter([now]).__next__)


def assert_persisted(db: Path, expected: StoredExecution) -> None:
    initialize_database(db)
    with read_transaction(db) as reader:
        assert repository.load(reader, expected.pipeline_id) == expected
        assert reader.execute("PRAGMA foreign_key_check").fetchall() == []


def test_claim_by_id_after_lost_response(db):
    first, second = create(db), create(db)
    blocked = claim_by_id(at(db, 101), second.job_ids["B"], RUNNER)
    assert blocked.decision is Decision.STATE_CONFLICT
    assert blocked.stored == second
    job_id = second.job_ids["A"]
    claim_by_id(at(db, 102), job_id, RUNNER)
    initialize_database(db)
    retry = claim_by_id(at(db, 103), job_id, OTHER)
    assert retry.decision is Decision.STATE_CONFLICT
    state = retry.stored.execution
    assert state.status is PipelineStatus.RUNNING
    assert state.jobs["A"].status is JobStatus.RUNNING
    assert state.jobs["A"].assignment == JobAssignment(
        runner_id=RUNNER, claimed_at=102, deadline=107
    )
    assert_persisted(db, retry.stored)
    assert_persisted(db, first)


def test_maximum_timeout_capped_at_pipeline_deadline(db):
    source = SINGLE.replace("timeout: 30", "timeout: 4294967295").replace(
        "timeout: 5", "timeout: 4294967295"
    )
    run = ExecutionStore(db, lambda: 1700000000).create_pipeline(
        REVISION, source
    )
    claimed = claim_by_id(at(db, 1700000010), run.job_ids["A"], RUNNER)
    assert claimed.decision is Decision.ACCEPTED
    assert claimed.stored.execution.jobs["A"].assignment == JobAssignment(
        runner_id=RUNNER, claimed_at=1700000010, deadline=5994967295
    )
    assert_persisted(db, claimed.stored)


def test_success_unlocks_dependents_once_and_finishes_after_last_job(db):
    run = create(db)
    for index, name in enumerate("ABCD"):
        now = 101 + 2 * index
        job_id = run.job_ids[name]
        claim = claim_by_id(at(db, now), job_id, RUNNER)
        assert claim.decision is Decision.ACCEPTED
        saved, decision = at(db, now + 1).report_result(
            job_id, RUNNER, SUCCESS, outputs_available=True
        )
        assert decision is Decision.ACCEPTED
        assert_persisted(db, saved)
        state = saved.execution
        assert state.jobs[name].finished_at == now + 1
        assert state.jobs[name].exit_code == 0
        assert state.jobs[name].result_received
        if name in "AB":
            child = state.jobs["BC"[index]]
            assert (
                child.status is JobStatus.QUEUED and child.queued_at == now + 1
            )
        if name != "D":
            assert (
                state.status is PipelineStatus.RUNNING
                and state.finished_at is None
            )
        else:
            assert (
                state.status is PipelineStatus.SUCCESS
                and state.finished_at == now + 1
            )
        retry = at(db, now + 2).report_result(
            job_id, RUNNER, SUCCESS, outputs_available=False
        )
        assert (
            retry.decision is Decision.IDENTICAL_RETRY and retry.stored == saved
        )
        assert_persisted(db, saved)


@pytest.mark.parametrize(
    ("runner", "result", "available", "decision"),
    [
        (OTHER, SUCCESS, True, Decision.WRONG_RUNNER),
        (RUNNER, SUCCESS, False, Decision.MISSING_OUTPUTS),
        (
            RUNNER,
            replace(SUCCESS, exit_code=None),
            True,
            Decision.INVALID_RESULT,
        ),
        (RUNNER, replace(FAILURE, exit_code=0), True, Decision.INVALID_RESULT),
    ],
)
def test_rejected_report_leaves_live_claim_intact(
    db, runner, result, available, decision
):
    job_id = create(db).job_ids["A"]
    running = claim_by_id(at(db, 101), job_id, RUNNER).stored
    rejected = at(db, 102).report_result(
        job_id, runner, result, outputs_available=available
    )
    assert rejected.decision is decision
    assert rejected.stored == running
    assert_persisted(db, running)


@pytest.mark.parametrize(
    ("runner", "retry", "decision"),
    [
        (RUNNER, FAILURE, Decision.IDENTICAL_RETRY),
        (OTHER, FAILURE, Decision.WRONG_RUNNER),
        (RUNNER, replace(FAILURE, error=None), Decision.RESULT_CONFLICT),
        (RUNNER, replace(FAILURE, exit_code=4), Decision.RESULT_CONFLICT),
        (
            RUNNER,
            replace(FAILURE, failure_reason=FailureReason.INTERNAL_ERROR),
            Decision.RESULT_CONFLICT,
        ),
        (RUNNER, TIMEOUT, Decision.RESULT_CONFLICT),
    ],
)
def test_retry_after_deadline_compares_original_report(
    db, runner, retry, decision
):
    job_id = create(db, SINGLE).job_ids["A"]
    original = claim_by_id(at(db, 101), job_id, RUNNER).stored.execution.jobs[
        "A"
    ]
    saved, accepted = at(db, 102).report_result(
        job_id, RUNNER, FAILURE, outputs_available=False
    )
    assert accepted is Decision.ACCEPTED
    assert saved.execution.jobs["A"] == replace(
        original,
        status=JobStatus.FAILED,
        result_received=True,
        finished_at=102,
        exit_code=3,
        error="command failed",
        failure_reason=FailureReason.EXECUTOR_FAILED,
    )
    assert saved.execution.status is PipelineStatus.FAILED
    assert_persisted(db, saved)
    response = at(db, 200).report_result(
        job_id, runner, retry, outputs_available=True
    )
    assert response.decision is decision and response.stored == saved
    assert_persisted(db, saved)


@pytest.mark.parametrize("report", [FAILURE, TIMEOUT, None])
def test_failed_branch_skips_descendants_and_outweighs_cancellation(db, report):
    run = create(db)
    job_id = run.job_ids["A"]
    claim_by_id(at(db, 101), job_id, RUNNER)
    if report is None:
        now = 109
        saved = at(db, now).advance_time(run.pipeline_id)
    else:
        now = 102
        response = at(db, now).report_result(
            job_id, RUNNER, report, outputs_available=True
        )
        assert response.decision is Decision.ACCEPTED
        saved = response.stored
    assert_persisted(db, saved)
    state = saved.execution
    job = state.jobs["A"]
    assert job.status is (report.outcome if report else JobStatus.TIMED_OUT)
    assert job.result_received == (report is not None)
    assert job.assignment is not None and job.assignment.deadline == 106
    assert job.finished_at == now
    for name in "BC":
        assert state.jobs[name].status is JobStatus.SKIPPED
        assert state.jobs[name].finished_at == now
    assert state.jobs["D"].status is JobStatus.QUEUED
    assert state.status is PipelineStatus.RUNNING and state.finished_at is None
    cancelled, decision = at(db, 110).cancel_pipeline(run.pipeline_id)
    assert decision is Decision.ACCEPTED
    assert cancelled.execution.status is PipelineStatus.FAILED
    assert (
        cancelled.execution.cancel_requested_at
        == cancelled.execution.finished_at
        == 110
    )
    assert cancelled.execution.jobs["D"].status is JobStatus.CANCELLED
    for name in "ABC":
        assert cancelled.execution.jobs[name] == state.jobs[name]
    assert_persisted(db, cancelled)
    retry = at(db, 150).report_result(
        job_id, RUNNER, report or TIMEOUT, outputs_available=True
    )
    assert retry.decision is (
        Decision.IDENTICAL_RETRY if report else Decision.STATE_CONFLICT
    )
    assert_persisted(db, cancelled)


def test_cancel_active_jobs_without_intermediate_state(db):
    run = create(db)
    job_id = run.job_ids["A"]
    claim_by_id(at(db, 101), job_id, RUNNER)
    with write_transaction(db) as connection:
        connection.execute("""CREATE TRIGGER reject_intermediate BEFORE UPDATE ON PIPELINE
            WHEN NEW.status = 'Cancelling' BEGIN SELECT RAISE(ABORT, 'intermediate'); END""")
    saved, decision = at(db, 102).cancel_pipeline(run.pipeline_id)
    assert decision is Decision.ACCEPTED
    state = saved.execution
    assert state.status is PipelineStatus.CANCELLED
    assert state.cancel_requested_at == state.finished_at == 102
    assert all(
        job.status is JobStatus.CANCELLED
        and job.finished_at == 102
        and not job.result_received
        for job in state.jobs.values()
    )
    with write_transaction(db) as connection:
        connection.execute("DROP TRIGGER reject_intermediate")
    assert_persisted(db, saved)
    late = at(db, 140).report_result(
        job_id, RUNNER, TIMEOUT, outputs_available=True
    )
    assert late.decision is Decision.STATE_CONFLICT
    assert_persisted(db, saved)


@pytest.mark.parametrize("operation", ["claim", "report", "cancel", "advance"])
def test_due_pipeline_wins_tie_even_when_command_rejected(db, operation):
    run = create(db, GRAPH.replace("timeout: 5", "timeout: 30"))
    job_id = run.job_ids["A"]
    claim_by_id(at(db, 101), job_id, RUNNER)
    store = at(db, 130)
    if operation == "advance":
        saved = store.advance_time(run.pipeline_id)
    else:
        if operation == "claim":
            response = claim_by_id(store, run.job_ids["D"], OTHER)
        elif operation == "report":
            response = store.report_result(
                job_id, RUNNER, TIMEOUT, outputs_available=True
            )
        else:
            response = store.cancel_pipeline(run.pipeline_id)
        assert response.decision is Decision.STATE_CONFLICT
        saved = response.stored
    state = saved.execution
    assert state.status is PipelineStatus.TIMED_OUT and state.finished_at == 130
    assert state.cancel_requested_at is None
    assert state.jobs["A"].status is JobStatus.TIMED_OUT
    assert not state.jobs["A"].result_received
    for name in "BCD":
        job = state.jobs[name]
        assert (
            job.status is JobStatus.CANCELLED
            and job.error == "pipeline_timeout"
        )
        assert job.finished_at == 130
    assert_persisted(db, saved)
    assert at(db, 140).advance_time(run.pipeline_id) == saved


def test_pipeline_expiry_preserves_finished_jobs(db):
    run = create(db)
    job_id = run.job_ids["A"]
    claim_by_id(at(db, 101), job_id, RUNNER)
    finished = at(db, 102).report_result(
        job_id, RUNNER, SUCCESS, outputs_available=True
    )
    expired = at(db, 135).advance_time(run.pipeline_id)
    assert expired.execution.finished_at == 135
    assert expired.execution.jobs["A"] == finished.stored.execution.jobs["A"]
    assert_persisted(db, expired)


def test_failure_between_job_and_pipeline_updates_rolls_back(db):
    run = create(db, SINGLE)
    job_id = run.job_ids["A"]
    running = claim_by_id(at(db, 101), job_id, RUNNER).stored
    with write_transaction(db) as connection:
        connection.execute("""CREATE TRIGGER fail_pipeline BEFORE UPDATE ON PIPELINE
            WHEN EXISTS (SELECT 1 FROM JOB WHERE result_received = 1)
            BEGIN SELECT RAISE(ABORT, 'after result'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="after result"):
        at(db, 102).report_result(
            job_id, RUNNER, SUCCESS, outputs_available=True
        )
    with write_transaction(db) as connection:
        assert repository.load(connection, run.pipeline_id) == running
        connection.execute("DROP TRIGGER fail_pipeline")
    assert_persisted(db, running)


def test_competing_reports_accept_only_one(db):
    job_id = create(db, SINGLE).job_ids["A"]
    claim_by_id(at(db, 101), job_id, RUNNER)
    barrier = Barrier(2, timeout=5)

    def report(result):
        barrier.wait()
        return at(db, 102).report_result(
            job_id, RUNNER, result, outputs_available=True
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(report, result) for result in (SUCCESS, FAILURE)]
        first, second = [future.result(timeout=10) for future in futures]
    assert {first.decision, second.decision} == {
        Decision.ACCEPTED,
        Decision.RESULT_CONFLICT,
    }
    assert first.stored == second.stored
    assert_persisted(db, first.stored)


def test_unknown_ids_and_unscoped_lookup(db):
    with pytest.raises(JobNotFoundError):
        claim_by_id(at(db, 100), JobId(99), RUNNER)
    with pytest.raises(PipelineNotFoundError):
        at(db, 100).cancel_pipeline(PipelineId(99))
    with pytest.raises(sqlite3.ProgrammingError, match="Job lookup requires"):
        with write_transaction(db) as connection:
            connection.execute("ROLLBACK")
            repository.load_for_job(connection, JobId(99))


def test_late_report_expires_job_while_independent_branch_can_finish(db):
    run = create(db)
    job_id = run.job_ids["A"]
    claim_by_id(at(db, 101), job_id, RUNNER)
    expired, decision = at(db, 106).report_result(
        job_id, RUNNER, SUCCESS, outputs_available=True
    )
    assert decision is Decision.STATE_CONFLICT
    assert expired.execution.jobs["A"].status is JobStatus.TIMED_OUT
    assert not expired.execution.jobs["A"].result_received
    assert expired.execution.status is PipelineStatus.RUNNING
    assert_persisted(db, expired)

    independent = run.job_ids["D"]
    assert (
        claim_by_id(at(db, 107), independent, OTHER).decision
        is Decision.ACCEPTED
    )
    finished, decision = at(db, 108).report_result(
        independent, OTHER, SUCCESS, outputs_available=True
    )
    assert decision is Decision.ACCEPTED
    assert finished.execution.jobs["D"].status is JobStatus.SUCCESS
    assert finished.execution.status is PipelineStatus.FAILED
    assert finished.execution.finished_at == 108
    assert_persisted(db, finished)


def test_already_cancelling_pipeline_does_not_expire(db):
    run = create(db)
    # Seed this defensive case directly. Normal cancellation commits a final state.
    with write_transaction(db) as connection:
        connection.execute(
            "UPDATE PIPELINE SET status = 'Cancelling', cancel_requested_at = 110 WHERE id = ?",
            (run.pipeline_id,),
        )
        before = repository.load(connection, run.pipeline_id)
    assert at(db, 150).advance_time(run.pipeline_id) == before
    assert_persisted(db, before)


@pytest.mark.parametrize("code", [2**32, 2**100])
def test_oversized_exit_code_rejected_before_storage_then_valid_retry(db, code):
    job_id = create(db, SINGLE).job_ids["A"]
    running = claim_by_id(at(db, 101), job_id, RUNNER).stored
    rejected = at(db, 102).report_result(
        job_id, RUNNER, replace(FAILURE, exit_code=code), outputs_available=True
    )
    assert rejected.decision is Decision.INVALID_RESULT
    assert_persisted(db, running)

    maximum = 2**32 - 1
    accepted = at(db, 103).report_result(
        job_id,
        RUNNER,
        replace(FAILURE, exit_code=maximum),
        outputs_available=True,
    )
    assert accepted.decision is Decision.ACCEPTED
    assert_persisted(db, accepted.stored)
    assert at(db, 104).get_job(job_id).exit_code == maximum
