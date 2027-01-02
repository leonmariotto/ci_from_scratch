"""Global scheduling and compatibility before assignment."""

from dataclasses import replace
from pathlib import Path

import pytest

from orchestrator.persistence import (
    ExecutionStore,
    RunnerNotFoundError,
    RunnerRegistration,
    read_transaction,
    repository,
    runners,
    write_transaction,
)
from orchestrator.persistence.dispatch import first_compatible
from orchestrator.persistence.repository import QueuedJob
from orchestrator.pipeline import (
    FailureReason,
    JobResult,
    JobStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
)

REVISION = TriggerRevision(
    "http://git/git/project.git", "a" * 40, "refs/heads/main", TriggerKind.PUSH
)
OTHER = replace(REVISION, repository_url="http://git/git/other.git")
RUNNER = RunnerRegistration(RunnerId(1), "worker", ("linux", "extra", "docker"))
SINGLE = """jobs:
  build: {image: alpine, commands: [], triggers: [push], timeout: 5}
"""
GRAPH = (
    SINGLE
    + """  test: {image: alpine, commands: [], triggers: [push], needs: [build]}
  excluded: {image: alpine, commands: [], triggers: []}
"""
)


@pytest.fixture
def store(tmp_path: Path) -> ExecutionStore:
    db = ExecutionStore.open(tmp_path / "db", lambda: 100)
    db.register_runner(RUNNER)
    return db


def queue(store: ExecutionStore) -> tuple[QueuedJob, ...]:
    with read_transaction(store.path) as connection:
        return tuple(repository.queued_jobs(connection))


def select(store: ExecutionStore) -> QueuedJob | None:
    with read_transaction(store.path) as connection:
        tags = runners.registered_tags(connection, RUNNER.runner_id)
        return first_compatible(repository.queued_jobs(connection), tags)


def test_fifo_across_repositories_and_tag_refresh(store):
    first = store.create_pipeline(
        REVISION,
        """jobs:
  hw: {image: alpine, commands: [], triggers: [push], tags: [hw]}
  full: {image: alpine, commands: [], triggers: [push], tags: [docker, linux]}
""",
    )
    second = store.create_pipeline(
        OTHER,
        """jobs:
  small: {image: alpine, commands: [], triggers: [push], tags: [docker]}
""",
    )
    expected = (
        QueuedJob(first.job_ids["hw"], first.pipeline_id, ("hw",)),
        QueuedJob(
            first.job_ids["full"], first.pipeline_id, ("docker", "linux")
        ),
        QueuedJob(second.job_ids["small"], second.pipeline_id, ("docker",)),
    )
    assert queue(store) == expected
    assert select(store) == expected[1]
    for tags, match in (
        (("docker",), expected[2]),
        (("linux",), None),
        (("Docker", "linux"), None),
        ((), None),
        (("hw",), expected[0]),
    ):
        store.register_runner(replace(RUNNER, tags=tags))
        assert select(store) == match
    assert queue(store) == expected


def test_newly_ready_lower_id_enters_last_and_survives_restart(store):
    first = store.create_pipeline(REVISION, GRAPH)
    store.claim_job(first.job_ids["build"], RUNNER.runner_id)
    assert queue(store) == ()
    second = replace(store, clock=lambda: 101).create_pipeline(OTHER, SINGLE)
    replace(store, clock=lambda: 102).report_result(
        first.job_ids["build"],
        RUNNER.runner_id,
        JobResult(outcome=JobStatus.SUCCESS, exit_code=0),
        outputs_available=True,
    )
    expected = (
        QueuedJob(second.job_ids["build"], second.pipeline_id, ()),
        QueuedJob(first.job_ids["test"], first.pipeline_id, ()),
    )
    assert expected[1].job_id < expected[0].job_id
    assert queue(store) == expected
    reopened = ExecutionStore.open(store.path, lambda: 103)
    reopened.register_runner(replace(RUNNER, tags=()))
    assert select(reopened) == expected[0]
    assert queue(reopened) == expected
    with read_transaction(store.path) as connection:
        for item, timestamp in zip(expected, (101, 102), strict=True):
            stored, name = repository.load_for_job(connection, item.job_id)
            assert stored.execution.jobs[name].queued_at == timestamp


@pytest.mark.parametrize("timeout", [False, True])
def test_blocked_branch_leaves_independent_work_available(store, timeout):
    stored = store.create_pipeline(
        REVISION,
        GRAPH
        + """  independent: {image: alpine, commands: [], triggers: [push]}
""",
    )
    build = stored.job_ids["build"]
    store.claim_job(build, RUNNER.runner_id)
    if timeout:
        replace(store, clock=lambda: 105).advance_time(stored.pipeline_id)
    else:
        store.report_result(
            build,
            RUNNER.runner_id,
            JobResult(
                outcome=JobStatus.FAILED,
                failure_reason=FailureReason.EXECUTOR_FAILED,
                exit_code=1,
            ),
            outputs_available=False,
        )
    assert queue(store) == (
        QueuedJob(stored.job_ids["independent"], stored.pipeline_id, ()),
    )


def test_scheduler_sees_local_changes_only_in_own_transaction(store):
    stored = store.create_pipeline(REVISION, SINGLE)
    with write_transaction(store.path) as connection:
        connection.execute("UPDATE PIPELINE SET status = 'Cancelling'")
        assert tuple(repository.queued_jobs(connection)) == ()
        assert queue(store)[0].pipeline_id == stored.pipeline_id


def test_unknown_runner_has_no_capabilities_to_offer(store):
    with (
        read_transaction(store.path) as connection,
        pytest.raises(RunnerNotFoundError),
    ):
        runners.registered_tags(connection, RunnerId(999))


@pytest.mark.parametrize("change", ["config_json = '{}'", "queued_at = NULL"])
def test_corrupt_candidate_is_reported_only_when_reached(store, change):
    first = store.create_pipeline(REVISION, SINGLE)
    second = store.create_pipeline(OTHER, SINGLE)
    with write_transaction(store.path) as connection:
        connection.execute(
            f"UPDATE JOB SET {change} WHERE id = ?", (second.job_ids["build"],)
        )
    if change.startswith("config_json"):
        assert select(store) == QueuedJob(
            first.job_ids["build"], first.pipeline_id, ()
        )
    with pytest.raises(repository.CorruptExecutionError):
        queue(store)
