"""Runner capabilities and live assignment views across transactions."""

from dataclasses import replace
from pathlib import Path

import pytest

from orchestrator.persistence import (
    ActiveJob,
    ExecutionStore,
    RegistrationDecision,
    RunnerNameConflictError,
    RunnerNotFoundError,
    RunnerRegistration,
    RunnerStatus,
    read_transaction,
    repository,
    write_transaction,
)
from orchestrator.pipeline import (
    JobStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
)

RUNNER = RunnerRegistration(RunnerId(17), "worker", ("docker", "linux"))
IDLE = RunnerRegistration(RunnerId(2), "idle", ())
REVISION = TriggerRevision(
    "http://git/git/project.git", "a" * 40, "refs/heads/main", TriggerKind.PUSH
)
SOURCE = """timeout: 30
jobs:
  build: {image: alpine, commands: [], triggers: [push], timeout: 5}
"""


@pytest.fixture
def store(tmp_path: Path) -> ExecutionStore:
    return ExecutionStore.open(tmp_path / "db", lambda: 100)


def at(store: ExecutionStore, now: int) -> ExecutionStore:
    """Fail if an operation takes more than one clock sample."""
    return replace(store, clock=iter([now]).__next__)


def test_registration_and_refresh(store):
    assert store.list_runners() == ()
    with pytest.raises(RunnerNotFoundError):
        store.get_runner(RUNNER.runner_id)
    created = store.register_runner(RUNNER)
    assert created.decision is RegistrationDecision.CREATED
    assert created.runner == RunnerStatus(
        RUNNER.runner_id, RUNNER.name, RUNNER.tags, 100, ()
    )
    refreshed = at(store, 101).register_runner(RUNNER)
    assert refreshed.decision is RegistrationDecision.REFRESHED
    assert refreshed.runner == replace(created.runner, last_seen_at=101)
    cleared = at(store, 102).register_runner(replace(RUNNER, tags=()))
    assert cleared.runner == replace(created.runner, tags=(), last_seen_at=102)
    reopened = ExecutionStore.open(store.path, lambda: 103)
    assert reopened.get_runner(RUNNER.runner_id) == cleared.runner


def test_refresh_and_conflict_preserve_assignments(store):
    store.register_runner(RUNNER)
    idle = store.register_runner(IDLE).runner
    pipelines = [store.create_pipeline(REVISION, SOURCE) for _ in range(2)]
    for p in pipelines:
        assignment = store.claim_next(RUNNER.runner_id)
        assert (
            assignment is not None and assignment.job_id == p.job_ids["build"]
        )
    with read_transaction(store.path) as connection:
        claimed = [
            repository.load(connection, p.pipeline_id) for p in pipelines
        ]
    expected = RunnerStatus(
        RUNNER.runner_id,
        RUNNER.name,
        ("hw",),
        101,
        tuple(
            ActiveJob(p.job_ids["build"], p.pipeline_id, "build", "project")
            for p in pipelines
        ),
    )
    result = at(store, 101).register_runner(replace(RUNNER, tags=("hw",)))
    assert result.runner == expected
    with pytest.raises(RunnerNameConflictError):
        at(store, 102).register_runner(replace(RUNNER, name="other"))
    reopened = ExecutionStore.open(store.path, lambda: 103)
    assert reopened.list_runners() == (idle, expected)
    assert reopened.get_runner(IDLE.runner_id) == idle
    with read_transaction(store.path) as connection:
        for pipeline in claimed:
            assert repository.load(connection, pipeline.pipeline_id) == pipeline
    reopened.cancel_pipeline(pipelines[0].pipeline_id)
    assert (
        reopened.get_runner(RUNNER.runner_id).current_jobs
        == expected.current_jobs[1:]
    )


@pytest.mark.parametrize("operation", ["get", "list", "refresh"])
def test_runner_views_commit_expiry_at_one_cutoff(store, operation):
    store.register_runner(RUNNER)
    pipelines = [store.create_pipeline(REVISION, SOURCE) for _ in range(2)]
    for _ in pipelines:
        assert store.claim_next(RUNNER.runner_id) is not None
    due = at(store, 105)
    if operation == "get":
        status = due.get_runner(RUNNER.runner_id)
    elif operation == "list":
        (status,) = due.list_runners()
    else:
        status = due.register_runner(RUNNER).runner
    assert status.current_jobs == ()
    assert status.last_seen_at == (105 if operation == "refresh" else 100)
    with read_transaction(store.path) as connection:
        for p in pipelines:
            state = repository.load(connection, p.pipeline_id).execution
            assert state.jobs["build"].status is JobStatus.TIMED_OUT


def test_invalid_stored_tags(store):
    store.register_runner(RUNNER)
    with write_transaction(store.path) as connection:
        connection.execute("UPDATE RUNNER SET tags_json = '[1]'")
    with pytest.raises(repository.CorruptExecutionError):
        store.list_runners()
