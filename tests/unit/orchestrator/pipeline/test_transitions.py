from dataclasses import replace
from types import MappingProxyType

import pytest

from orchestrator.pipeline import (
    FailureReason,
    JobAssignment,
    JobExecution,
    JobStatus,
    PipelineExecution,
    PipelineStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
    initialize_pipeline,
    start_execution,
)
from orchestrator.pipeline.transitions import (
    evaluate_pipeline_outcome,
    propagate_dependencies,
)

# Declare descendants first so insertion order cannot substitute for DAG order.
SOURCE = """
jobs:
  publish: {image: alpine, commands: [], triggers: [push], needs: [join]}
  join: {image: alpine, commands: [], triggers: [push], needs: [left, right]}
  left: {image: alpine, commands: [], triggers: [push], needs: [root]}
  right: {image: alpine, commands: [], triggers: [push], needs: [root]}
  root: {image: alpine, commands: [], triggers: [push]}
  independent: {image: alpine, commands: [], triggers: [push]}
"""


def execution(source: str) -> PipelineExecution:
    revision = TriggerRevision(
        "https://example.org/project",
        "a" * 40,
        "refs/heads/main",
        TriggerKind.PUSH,
    )
    return start_execution(
        initialize_pipeline(
            revision, source, created_at=1000, default_timeout_seconds=120
        )
    )


def running(job: JobExecution, now: int) -> JobExecution:
    return replace(
        job,
        status=JobStatus.RUNNING,
        assignment=JobAssignment(
            runner_id=RunnerId(1), claimed_at=now, deadline=1120
        ),
    )


def succeeded(job: JobExecution, now: int) -> JobExecution:
    return replace(
        job,
        status=JobStatus.SUCCESS,
        finished_at=now,
        result_received=True,
        exit_code=0,
    )


def test_chain_releases_only_immediate_successors():
    state = execution("""
jobs:
  A: {image: alpine, commands: [], triggers: [push]}
  B: {image: alpine, commands: [], triggers: [push], needs: [A]}
  C: {image: alpine, commands: [], triggers: [push], needs: [B]}
""")
    jobs = dict(state.jobs)
    jobs["A"] = succeeded(running(jobs["A"], 1001), 1002)
    updated = propagate_dependencies(state.graph, jobs, now=1003)
    assert isinstance(updated, MappingProxyType)
    assert jobs["B"].status is JobStatus.PENDING
    assert updated["B"] == replace(
        jobs["B"], status=JobStatus.QUEUED, queued_at=1003
    )
    assert updated["C"].status is JobStatus.PENDING

    jobs = dict(updated)
    jobs["B"] = succeeded(running(jobs["B"], 1004), 1005)
    updated = propagate_dependencies(state.graph, jobs, now=1005)
    assert updated["C"] == replace(
        jobs["C"], status=JobStatus.QUEUED, queued_at=1005
    )
    assert propagate_dependencies(state.graph, updated, now=1010) == updated


@pytest.fixture
def diamond() -> PipelineExecution:
    state = execution(SOURCE)
    jobs = dict(state.jobs)
    jobs["root"] = succeeded(running(jobs["root"], 1001), 1002)
    return replace(
        state,
        status=PipelineStatus.RUNNING,
        jobs=propagate_dependencies(state.graph, jobs, now=1002),
    )


@pytest.mark.parametrize(
    ("first", "last"), [("left", "right"), ("right", "left")]
)
def test_diamond_waits_for_both_parents(diamond, first, last):
    graph = diamond.graph
    jobs = dict(diamond.jobs)
    jobs[first] = succeeded(running(jobs[first], 1003), 1005)
    jobs[last] = running(jobs[last], 1004)
    assert propagate_dependencies(graph, jobs, now=1005) == jobs

    jobs[last] = succeeded(jobs[last], 1006)
    updated = propagate_dependencies(graph, jobs, now=1006)
    assert updated["join"] == replace(
        jobs["join"], status=JobStatus.QUEUED, queued_at=1006
    )
    assert updated["publish"].status is JobStatus.PENDING
    assert propagate_dependencies(graph, updated, now=1010) == updated


@pytest.mark.parametrize("outcome", [JobStatus.FAILED, JobStatus.TIMED_OUT])
def test_blocked_branch_skips_transitively_while_sibling_runs(diamond, outcome):
    graph = diamond.graph
    jobs = dict(diamond.jobs)
    jobs["left"] = running(jobs["left"], 1003)
    jobs["right"] = replace(
        running(jobs["right"], 1004),
        status=outcome,
        finished_at=1005,
        result_received=True,
        failure_reason=FailureReason.INTERNAL_ERROR
        if outcome is JobStatus.FAILED
        else None,
    )

    updated = propagate_dependencies(graph, jobs, now=1006)
    for name in ("join", "publish"):
        assert jobs[name].status is JobStatus.PENDING
        assert updated[name] == replace(
            jobs[name], status=JobStatus.SKIPPED, finished_at=1006
        )
    for name in ("root", "left", "right", "independent"):
        assert updated[name] is jobs[name]
    assert propagate_dependencies(graph, updated, now=1010) == updated


TWO_JOBS = """
jobs:
  A: {image: alpine, commands: [], triggers: [push]}
  B: {image: alpine, commands: [], triggers: [push]}
"""


def test_unclaimed_pipeline_stays_queued():
    state = execution(SOURCE)
    assert state.status is PipelineStatus.QUEUED
    assert evaluate_pipeline_outcome(state, now=1001) is state


@pytest.mark.parametrize(
    "active", [JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RUNNING]
)
def test_failure_waits_for_remaining_work(active):
    state = execution(TWO_JOBS)
    jobs = dict(state.jobs)
    jobs["A"] = replace(jobs["A"], status=JobStatus.FAILED, finished_at=1005)
    jobs["B"] = replace(jobs["B"], status=active)
    state = replace(state, jobs=jobs, status=PipelineStatus.RUNNING)
    assert evaluate_pipeline_outcome(state, now=1006) is state
    assert state.finished_at is None


@pytest.mark.parametrize(
    "source", ["jobs: [", TWO_JOBS.replace("[push]", "[]")]
)
def test_initial_failure_survives_expiry(source):
    state = execution(source)
    assert state.status is PipelineStatus.FAILED
    assert state.finished_at == 1000
    assert (
        evaluate_pipeline_outcome(state, now=1200, pipeline_expired=True)
        is state
    )


@pytest.mark.parametrize(
    ("a", "b", "cancelled_at", "expired", "expected"),
    [
        (
            JobStatus.FAILED,
            JobStatus.CANCELLED,
            None,
            True,
            PipelineStatus.TIMED_OUT,
        ),
        (
            JobStatus.FAILED,
            JobStatus.SUCCESS,
            None,
            False,
            PipelineStatus.FAILED,
        ),
        (
            JobStatus.TIMED_OUT,
            JobStatus.SUCCESS,
            None,
            False,
            PipelineStatus.FAILED,
        ),
        (
            JobStatus.SKIPPED,
            JobStatus.SKIPPED,
            None,
            False,
            PipelineStatus.FAILED,
        ),
        (
            JobStatus.FAILED,
            JobStatus.CANCELLED,
            1005,
            False,
            PipelineStatus.FAILED,
        ),
        (
            JobStatus.TIMED_OUT,
            JobStatus.CANCELLED,
            1005,
            False,
            PipelineStatus.FAILED,
        ),
        (
            JobStatus.SUCCESS,
            JobStatus.CANCELLED,
            1005,
            False,
            PipelineStatus.CANCELLED,
        ),
        (
            JobStatus.SUCCESS,
            JobStatus.SKIPPED,
            None,
            False,
            PipelineStatus.SUCCESS,
        ),
        (
            JobStatus.SUCCESS,
            JobStatus.SUCCESS,
            None,
            False,
            PipelineStatus.SUCCESS,
        ),
    ],
)
def test_pipeline_outcome_precedence(a, b, cancelled_at, expired, expected):
    state = execution(TWO_JOBS)
    now = 1123 if expired else 1005
    state = replace(
        state,
        status=PipelineStatus.CANCELLING
        if cancelled_at is not None
        else PipelineStatus.RUNNING,
        cancel_requested_at=cancelled_at,
        jobs={
            "A": replace(state.jobs["A"], status=a, finished_at=1004),
            "B": replace(state.jobs["B"], status=b, finished_at=now),
        },
    )
    result = evaluate_pipeline_outcome(state, now=now, pipeline_expired=expired)
    assert state.finished_at is None
    assert result.status is expected
    assert result == replace(state, status=expected, finished_at=now)
    assert (
        evaluate_pipeline_outcome(result, now=1200, pipeline_expired=True)
        is result
    )


def test_unclaimed_pipeline_expiry_after_all_jobs_cancelled():
    state = execution(TWO_JOBS)
    jobs = {
        name: replace(
            job,
            status=JobStatus.CANCELLED,
            error="pipeline_timeout",
            finished_at=1123,
        )
        for name, job in state.jobs.items()
    }
    state = replace(state, jobs=jobs)
    result = evaluate_pipeline_outcome(state, now=1123, pipeline_expired=True)
    assert result == replace(
        state, status=PipelineStatus.TIMED_OUT, finished_at=1123
    )
