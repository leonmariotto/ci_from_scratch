"""Status reads advance whole executions and return only committed data."""

import sqlite3
from pathlib import Path
from unittest.mock import Mock

import pytest

from orchestrator.persistence import (
    ExecutionStore,
    JobId,
    JobNotFoundError,
    JobSnapshot,
    PipelineId,
    PipelineNotFoundError,
    PipelineSnapshot,
    RepositoryRevision,
    RunnerSummary,
    StoredExecution,
    initialize_database,
    read_transaction,
    repository,
    write_transaction,
)
from orchestrator.pipeline import (
    FailureReason,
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
SOURCE = """timeout: 10
jobs:
  build: {image: alpine, commands: [], triggers: [push], timeout: 5}
  Build: {image: alpine, commands: [], triggers: [push], timeout: 5}
  test: {image: alpine, commands: [], triggers: [push], needs: [build]}
"""
RUNNER = RunnerId(7)


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "orchestrator.db"
    initialize_database(path)
    with write_transaction(path) as connection:
        connection.execute(
            "INSERT INTO RUNNER VALUES (?, 'linux', '[]', 100)", (RUNNER,)
        )
    return path


def create(db: Path, now: int = 100, source: str = SOURCE) -> StoredExecution:
    return ExecutionStore(db, lambda: now).create_pipeline(REVISION, source)


def reopen(db: Path, run: StoredExecution) -> StoredExecution:
    initialize_database(db)
    with read_transaction(db) as reader:
        return repository.load(reader, run.pipeline_id)


def test_job_read_at_claim_deadline_finishes_siblings_and_pipeline(db):
    run = create(db)
    store = ExecutionStore(db, lambda: 101)
    for name in ("build", "Build"):
        claim_by_id(store, run.job_ids[name], RUNNER)
    clock = Mock(side_effect=[106, 107])
    snapshot = ExecutionStore(db, clock).get_job(run.job_ids["build"])
    clock.assert_called_once_with()
    assert snapshot == JobSnapshot(
        job_id=run.job_ids["build"],
        pipeline_id=run.pipeline_id,
        repository=RepositoryRevision(
            REVISION.repository_url, REVISION.commit_sha
        ),
        ref=REVISION.ref,
        name="build",
        status=JobStatus.TIMED_OUT,
        failure_reason=None,
        exit_code=None,
        runner=RunnerSummary(RUNNER, "linux"),
    )
    state = reopen(db, run).execution
    assert state.status is PipelineStatus.FAILED
    assert state.finished_at == 106
    assert state.jobs["Build"].status is JobStatus.TIMED_OUT
    assert state.jobs["test"].status is JobStatus.SKIPPED
    assert all(job.finished_at == 106 for job in state.jobs.values())


@pytest.mark.parametrize("view", ["pipeline", "jobs"])
def test_pipeline_deadline_wins_over_claim_deadline(db, view):
    run = create(db)
    claim_by_id(ExecutionStore(db, lambda: 105), run.job_ids["build"], RUNNER)
    clock = Mock(side_effect=[110, 111])
    store = ExecutionStore(db, clock)
    if view == "pipeline":
        snapshot = store.get_pipeline(run.pipeline_id)
        assert snapshot.pipeline_id == run.pipeline_id
        assert snapshot.deadline == 110
        assert snapshot.status is PipelineStatus.TIMED_OUT
        assert snapshot.validation_error is None
        jobs = snapshot.jobs
    else:
        jobs = store.list_pipeline_jobs(run.pipeline_id)
    clock.assert_called_once_with()
    assert [job.job_id for job in jobs] == list(run.job_ids.values())
    assert [job.name for job in jobs] == ["build", "Build", "test"]
    assert [job.status for job in jobs] == [
        JobStatus.TIMED_OUT,
        JobStatus.CANCELLED,
        JobStatus.CANCELLED,
    ]
    assert jobs[1].runner is None
    state = reopen(db, run).execution
    assert state.status is PipelineStatus.TIMED_OUT and state.finished_at == 110
    assert all(state.jobs[job.name].status is job.status for job in jobs)
    assert state.jobs["test"].error == "pipeline_timeout"


def test_list_uses_one_timestamp_across_all_runs(db):
    assert ExecutionStore(db, lambda: 100).list_pipelines() == ()
    first = create(db, 100)
    second = create(db, 100)
    later = create(db, 101)
    invalid = create(db, source="jobs: [")
    clock = Mock(side_effect=[110, 111, 112, 113])
    snapshots = ExecutionStore(db, clock).list_pipelines()
    clock.assert_called_once_with()
    assert [item.pipeline_id for item in snapshots] == [
        run.pipeline_id for run in (first, second, later, invalid)
    ]
    assert [item.status for item in snapshots] == [
        PipelineStatus.TIMED_OUT,
        PipelineStatus.TIMED_OUT,
        PipelineStatus.QUEUED,
        PipelineStatus.FAILED,
    ]
    for item, run in zip(snapshots[:2], (first, second), strict=True):
        assert all(job.status is JobStatus.CANCELLED for job in item.jobs)
        assert reopen(db, run).execution.finished_at == 110
    assert reopen(db, later) == later
    assert invalid.execution.validation_error is not None
    assert snapshots[-1] == PipelineSnapshot(
        pipeline_id=invalid.pipeline_id,
        repository=RepositoryRevision(
            REVISION.repository_url, REVISION.commit_sha
        ),
        ref=REVISION.ref,
        status=PipelineStatus.FAILED,
        deadline=10900,
        validation_error=invalid.execution.validation_error,
        jobs=(),
    )


@pytest.mark.parametrize(
    "result",
    [
        JobResult(outcome=JobStatus.SUCCESS, exit_code=0),
        JobResult(
            outcome=JobStatus.FAILED,
            failure_reason=FailureReason.EXECUTOR_FAILED,
            exit_code=2,
        ),
    ],
)
def test_assigned_result_matches_in_every_view(db, result):
    run = create(db)
    job_id = run.job_ids["Build"]
    store = ExecutionStore(db, lambda: 101)
    claim_by_id(store, job_id, RUNNER)
    store.report_result(job_id, RUNNER, result, outputs_available=True)
    initialize_database(db)
    reader = ExecutionStore(db, lambda: 102)
    job = reader.get_job(job_id)
    assert job.status is result.outcome
    assert job.failure_reason is result.failure_reason
    assert job.exit_code == result.exit_code
    assert job.runner == RunnerSummary(RUNNER, "linux")
    assert reader.get_pipeline(run.pipeline_id).jobs[1] == job
    assert reader.list_pipeline_jobs(run.pipeline_id)[1] == job
    assert reader.list_pipelines()[0].jobs[1] == job


def test_list_failure_rolls_back_earlier_expiry(db):
    first, second = create(db), create(db)
    with write_transaction(db) as connection:
        connection.execute(f"""CREATE TRIGGER fail_second BEFORE UPDATE ON PIPELINE
            WHEN NEW.id = {second.pipeline_id} AND
            (SELECT status FROM PIPELINE WHERE id = {first.pipeline_id}) = 'TimedOut'
            BEGIN SELECT RAISE(ABORT, 'second pipeline'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="second pipeline"):
        ExecutionStore(db, lambda: 110).list_pipelines()
    with write_transaction(db) as connection:
        connection.execute("DROP TRIGGER fail_second")
    assert reopen(db, first) == first
    assert reopen(db, second) == second


def test_invalid_runner_lookup_rolls_back_expiry(db, monkeypatch):
    run = create(db)
    running = claim_by_id(
        ExecutionStore(db, lambda: 101), run.job_ids["Build"], RUNNER
    ).stored
    monkeypatch.setattr(repository, "runner_names", lambda *_: {})
    with pytest.raises(
        repository.CorruptExecutionError, match="Missing assigned runner"
    ):
        ExecutionStore(db, lambda: 110).get_pipeline(run.pipeline_id)
    assert reopen(db, run) == running


def test_missing_ids(db):
    store = ExecutionStore(db, lambda: 100)
    with pytest.raises(JobNotFoundError):
        store.get_job(JobId(1))
    with pytest.raises(PipelineNotFoundError):
        store.get_pipeline(PipelineId(1))
    with pytest.raises(PipelineNotFoundError):
        store.list_pipeline_jobs(PipelineId(1))
