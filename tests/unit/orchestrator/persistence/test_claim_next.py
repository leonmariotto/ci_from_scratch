"""One independent runner poll per SQLite write transaction."""

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier

import pytest

from orchestrator import pipeline
from orchestrator.persistence import (
    ArtifactSpec,
    Dependency,
    ExecutionStore,
    JobSpecification,
    RepositoryRevision,
    RunnerNotFoundError,
    RunnerRegistration,
    dispatch,
    read_transaction,
    repository,
    write_transaction,
)
from orchestrator.pipeline import (
    JobAssignment,
    JobResult,
    JobStatus,
    PipelineStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
)

REVISION = TriggerRevision(
    "http://git/git/project.git", "a" * 40, "refs/heads/main", TriggerKind.PUSH
)
RUNNER = RunnerId(17)
MINIMAL = """jobs:
  build: {image: alpine, commands: [], triggers: [push]}
"""


@pytest.fixture
def store(tmp_path: Path) -> ExecutionStore:
    db = ExecutionStore.open(tmp_path / "db", lambda: 100)
    db.register_runner(RunnerRegistration(RUNNER, "worker", ()))
    return db


def at(store: ExecutionStore, now: int) -> ExecutionStore:
    return replace(store, clock=iter([now]).__next__)


def test_unknown_runner_and_minimal_job(store):
    run = store.create_pipeline(REVISION, MINIMAL)
    with pytest.raises(RunnerNotFoundError):
        store.claim_next(RunnerId(99))
    assert at(store, 102).claim_next(RUNNER) == JobSpecification(
        job_id=run.job_ids["build"],
        pipeline_id=run.pipeline_id,
        name="build",
        deadline=702,
        repository=RepositoryRevision(
            REVISION.repository_url, REVISION.commit_sha
        ),
        image="alpine",
        commands=(),
        env=(),
        artifacts=None,
        dependencies=(),
    )
    assert store.get_runner(RUNNER).last_seen_at == 102
    with read_transaction(store.path) as connection:
        state = repository.load(connection, run.pipeline_id).execution
        assert state.status is PipelineStatus.RUNNING
        assert state.jobs["build"].status is JobStatus.RUNNING
        assert state.jobs["build"].assignment == JobAssignment(
            runner_id=RUNNER, claimed_at=102, deadline=702
        )


def test_direct_dependencies_and_resolved_configuration(store):
    run = store.create_pipeline(
        REVISION,
        """timeout: 30
jobs:
  root: {image: alpine, commands: [], triggers: [push]}
  Build.x:
    image: alpine
    commands: []
    triggers: [push]
    needs: [root]
    artifacts: {paths: [dist]}
  lint: {image: alpine, commands: [], triggers: [push]}
  test:
    image: python:3.13
    commands: [prepare, check]
    env: [MODE=fast, CI=1]
    triggers: [push]
    needs: [lint, Build.x]
    artifacts: {paths: [reports, logs], expire_in: 2d}
""",
    )
    for name in ("root", "Build.x", "lint"):
        job = store.claim_next(RUNNER)
        assert job is not None and job.name == name
        store.report_result(
            job.job_id,
            RUNNER,
            JobResult(outcome=JobStatus.SUCCESS, exit_code=0),
            outputs_available=True,
        )
    spec = at(store, 104).claim_next(RUNNER)
    assert spec is not None and spec.name == "test"
    assert spec.deadline == 130
    assert spec.image == "python:3.13"
    assert spec.commands == ("prepare", "check")
    assert spec.env == ("MODE=fast", "CI=1")
    assert spec.artifacts == ArtifactSpec(("reports", "logs"), "2d")
    assert spec.dependencies == (
        Dependency(run.job_ids["lint"], "lint", False),
        Dependency(run.job_ids["Build.x"], "Build.x", True),
    )


def test_empty_poll_commits_timeouts_and_last_seen(store):
    running = store.create_pipeline(
        REVISION,
        """jobs:
  short: {image: alpine, commands: [], triggers: [push], timeout: 5}
""",
    )
    assert store.claim_next(RUNNER) is not None
    queued = store.create_pipeline(REVISION, "timeout: 5\n" + MINIMAL)
    assert at(store, 105).claim_next(RUNNER) is None
    with read_transaction(store.path) as connection:
        state = repository.load(connection, running.pipeline_id).execution
        assert state.jobs["short"].status is JobStatus.TIMED_OUT
        assert state.status is PipelineStatus.FAILED
        state = repository.load(connection, queued.pipeline_id).execution
        assert state.status is PipelineStatus.TIMED_OUT
        assert state.jobs["build"].status is JobStatus.CANCELLED
        assert connection.execute(
            "SELECT last_seen_at FROM RUNNER"
        ).fetchone() == (105,)


def test_lost_response_and_registration_refresh(store):
    first = store.create_pipeline(REVISION, "timeout: 10\n" + MINIMAL)
    second = store.create_pipeline(
        REVISION,
        """jobs:
  hw: {image: alpine, commands: [], triggers: [push], tags: [hw]}
""",
    )
    store.claim_next(RUNNER)
    reopened = ExecutionStore.open(store.path, lambda: 105)
    assert reopened.claim_next(RUNNER) is None
    reopened.register_runner(RunnerRegistration(RUNNER, "worker", ("hw",)))
    next_job = reopened.claim_next(RUNNER)
    assert next_job is not None and next_job.job_id == second.job_ids["hw"]
    assert at(reopened, 110).claim_next(RUNNER) is None
    with read_transaction(store.path) as connection:
        state = repository.load(connection, first.pipeline_id).execution
        assert state.status is PipelineStatus.TIMED_OUT
        assert state.jobs["build"].assignment == JobAssignment(
            runner_id=RUNNER, claimed_at=100, deadline=110
        )
        assert state.jobs["build"].status is JobStatus.TIMED_OUT


def test_skip_expired_and_incompatible_candidates(store):
    store.create_pipeline(REVISION, "timeout: 5\n" + MINIMAL)
    store.create_pipeline(
        REVISION,
        """jobs:
  hw: {image: alpine, commands: [], triggers: [push], tags: [hw]}
""",
    )
    last = store.create_pipeline(REVISION, MINIMAL)
    job = at(store, 105).claim_next(RUNNER)
    assert job is not None and job.pipeline_id == last.pipeline_id


@pytest.mark.parametrize("count", [1, 2])
def test_competing_polls_have_one_owner_per_job(store, count):
    other = RunnerId(2)
    store.register_runner(RunnerRegistration(other, "other", ()))
    runs = [store.create_pipeline(REVISION, MINIMAL) for _ in range(count)]
    barrier = Barrier(2, timeout=5)

    def poll(runner_id: RunnerId) -> JobSpecification | None:
        barrier.wait()
        return store.claim_next(runner_id)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(poll, (RUNNER, other), timeout=10))
    assert results.count(None) == 2 - count
    owners = {
        spec.job_id: runner
        for runner, spec in zip((RUNNER, other), results, strict=True)
        if spec is not None
    }
    assert set(owners) == {run.job_ids["build"] for run in runs}
    with read_transaction(store.path) as connection:
        for run in runs:
            state = repository.load(connection, run.pipeline_id).execution
            assignment = state.jobs["build"].assignment
            assert assignment is not None
            assert assignment.runner_id == owners[run.job_ids["build"]]


def test_construction_failure_rolls_back_claim_and_poll(store, monkeypatch):
    run = store.create_pipeline(REVISION, MINIMAL)

    def fail(stored, name):
        assert stored.execution.jobs[name].status is JobStatus.RUNNING
        raise RuntimeError("construction failed")

    with monkeypatch.context() as patch:
        patch.setattr(dispatch, "build_specification", fail)
        with pytest.raises(RuntimeError, match="construction failed"):
            at(store, 101).claim_next(RUNNER)
    reopened = ExecutionStore.open(store.path, lambda: 102)
    with read_transaction(store.path) as connection:
        assert repository.load(connection, run.pipeline_id) == run
    assert reopened.get_runner(RUNNER).last_seen_at == 100
    spec = reopened.claim_next(RUNNER)
    assert spec is not None and spec.job_id == run.job_ids["build"]


def test_write_failure_rolls_back_expiry(store):
    expired = store.create_pipeline(REVISION, "timeout: 5\n" + MINIMAL)
    ready = store.create_pipeline(REVISION, MINIMAL)
    with write_transaction(store.path) as connection:
        connection.execute("""CREATE TRIGGER fail_assignment AFTER UPDATE ON JOB
            WHEN NEW.status = 'Running'
            BEGIN SELECT RAISE(ABORT, 'assignment failed'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="assignment failed"):
        at(store, 105).claim_next(RUNNER)
    with read_transaction(store.path) as connection:
        for run in (expired, ready):
            assert repository.load(connection, run.pipeline_id) == run


@pytest.mark.parametrize(
    "decision",
    [
        pipeline.CommandDecision.STATE_CONFLICT,
        pipeline.CommandDecision.ACCEPTED,
    ],
)
def test_inconsistent_transition_is_not_an_empty_queue(
    store, monkeypatch, decision
):
    run = store.create_pipeline(REVISION, MINIMAL)
    monkeypatch.setattr(
        pipeline,
        "claim_job",
        lambda *args, **kwargs: pipeline.CommandResult(run.execution, decision),
    )
    with pytest.raises(repository.CorruptExecutionError):
        store.claim_next(RUNNER)
