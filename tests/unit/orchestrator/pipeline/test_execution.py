from dataclasses import FrozenInstanceError, replace
from types import MappingProxyType

import pytest

from orchestrator.pipeline import (
    FailureReason,
    JobAssignment,
    JobStatus,
    PipelineStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
    initialize_pipeline,
    start_execution,
)

REVISION = TriggerRevision(
    "https://example.org/project", "a" * 40, "refs/heads/main", TriggerKind.PUSH
)
SOURCE = """
timeout: 120
jobs:
  Build:
    image: alpine
    commands: [make]
    triggers: [push]
    env: [KEY=sentinel]
    tags: [linux]
    timeout: 10
    artifacts: {paths: [out], expire_in: 1h}
  build: {image: alpine, commands: [], triggers: [push], needs: [Build]}
"""


def initialize(source=SOURCE):
    return initialize_pipeline(
        REVISION, source, created_at=1000, default_timeout_seconds=600
    )


@pytest.mark.parametrize(
    ("source", "status", "finished_at", "job_statuses"),
    [
        ("timeout: 120\njobs: [", PipelineStatus.FAILED, 1000, ()),
        (
            SOURCE.replace("[push]", "[]", 1),
            PipelineStatus.FAILED,
            1000,
            (JobStatus.SKIPPED, JobStatus.SKIPPED),
        ),
        (
            SOURCE,
            PipelineStatus.QUEUED,
            None,
            (JobStatus.QUEUED, JobStatus.PENDING),
        ),
    ],
)
def test_start_execution(source, status, finished_at, job_statuses):
    initial = initialize(source)
    state = start_execution(initial)
    assert state.status is initial.status is status
    assert state.revision is initial.revision
    assert state.source == source
    assert state.validation_error == initial.validation_error
    assert state.created_at == 1000
    assert state.timeout_seconds == initial.timeout_seconds
    assert state.deadline == initial.deadline
    assert state.finished_at == finished_at
    assert state.cancel_requested_at is None
    assert state.graph is initial.graph
    assert tuple(state.jobs) == tuple(initial.jobs)
    for name, expected in zip(state.jobs, job_statuses, strict=True):
        job = state.jobs[name]
        original = initial.jobs[name]
        assert job.name == name
        assert job.status is original.status is expected
        assert job.queued_at == original.queued_at
        assert job.finished_at == original.finished_at
        assert job.assignment is None
        assert job.result_received is False
        assert job.failure_reason is job.exit_code is job.error is None


def test_configuration_is_immutable_and_case_sensitive():
    initial = initialize()
    state = start_execution(initial)
    assert isinstance(state.jobs, MappingProxyType)
    assert isinstance(state.graph.predecessors, MappingProxyType)
    assert isinstance(state.graph.dependents, MappingProxyType)
    assert state.jobs["build"].needs == ("Build",)
    job = state.jobs["Build"]
    assert job.image == "alpine"
    assert job.commands == ("make",)
    assert job.triggers == ("push",)
    assert job.env == ("KEY=sentinel",)
    assert job.tags == ("linux",)
    assert job.timeout_seconds == 10
    assert job.artifacts is initial.jobs["Build"].artifacts
    assert job.artifacts and job.artifacts.paths == ("out",)
    assert "sentinel" not in repr(state)
    with pytest.raises(FrozenInstanceError):
        job.__setattr__("queued_at", 42)
    with pytest.raises(FrozenInstanceError):
        state.__setattr__("deadline", 42)


def test_snapshot_copies_isolate_jobs_and_preserve_completed_work():
    initial = initialize()
    first = start_execution(initial)
    second = start_execution(initial)
    assert first == second
    assert first.jobs is not second.jobs
    assert first.jobs["Build"] is not second.jobs["Build"]

    assignment = JobAssignment(
        runner_id=RunnerId(1), claimed_at=1001, deadline=1011
    )
    jobs = dict(first.jobs)
    jobs["Build"] = replace(
        jobs["Build"],
        assignment=assignment,
        status=JobStatus.FAILED,
        finished_at=1005,
        result_received=True,
        failure_reason=FailureReason.EXECUTOR_FAILED,
        exit_code=1,
        error="private output",
    )
    jobs["build"] = replace(
        jobs["build"], status=JobStatus.SKIPPED, finished_at=1005
    )
    completed = replace(
        first, jobs=jobs, status=PipelineStatus.FAILED, finished_at=1005
    )
    copied = replace(completed)
    jobs.clear()
    assert copied == completed
    assert copied.status is PipelineStatus.FAILED
    assert copied.finished_at == copied.jobs["Build"].finished_at == 1005
    assert copied.jobs["Build"].assignment == assignment
    assert copied.jobs["Build"].queued_at == 1000
    assert "private output" not in repr(copied)
    assert first == second == start_execution(initial)
