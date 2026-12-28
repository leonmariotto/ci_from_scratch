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
from orchestrator.pipeline.transitions import propagate_dependencies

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
