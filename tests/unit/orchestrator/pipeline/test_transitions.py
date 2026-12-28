from dataclasses import replace
from types import MappingProxyType
from unittest.mock import patch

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
    advance_time,
    initialize_pipeline,
    reconcile_execution,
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


def running(job: JobExecution, now: int, deadline: int = 1120) -> JobExecution:
    return replace(
        job,
        status=JobStatus.RUNNING,
        assignment=JobAssignment(
            runner_id=RunnerId(1), claimed_at=now, deadline=deadline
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


@pytest.mark.parametrize("now", [1120, 1121])
def test_unclaimed_pipeline_deadline(now):
    state = execution(SOURCE)
    assert advance_time(state, now=1119) is state
    result = advance_time(state, now=now)
    assert result.status is PipelineStatus.TIMED_OUT
    assert result.finished_at == now
    assert result.cancel_requested_at is None
    for name, job in state.jobs.items():
        assert result.jobs[name] == replace(
            job,
            status=JobStatus.CANCELLED,
            error="pipeline_timeout",
            finished_at=now,
        )
    assert advance_time(result, now=now) is result
    assert advance_time(result, now=1200) is result


@pytest.mark.parametrize(
    "source", ["jobs: [", TWO_JOBS.replace("[push]", "[]")]
)
def test_deadline_preserves_initial_failure(source):
    state = execution(source)
    assert advance_time(state, now=1120) is state
    assert reconcile_execution(state, now=1200) is state


def test_cancelling_pipeline_ignores_job_and_pipeline_deadlines():
    state = execution(TWO_JOBS)
    jobs = dict(state.jobs)
    jobs["A"] = running(jobs["A"], 1001, 1011)
    state = replace(
        state,
        status=PipelineStatus.CANCELLING,
        cancel_requested_at=1005,
        jobs=jobs,
    )
    assert advance_time(state, now=1011) is state
    assert advance_time(state, now=1120) is state
    assert reconcile_execution(state, now=1120) is state


def test_recovery_reconciles_overdue_jobs_once(diamond):
    jobs = dict(diamond.jobs)
    jobs["left"] = running(jobs["left"], 1003, 1011)
    state = replace(diamond, jobs=jobs)
    with patch(
        "orchestrator.pipeline.transitions.propagate_dependencies",
        wraps=propagate_dependencies,
    ) as propagate:
        recovered = reconcile_execution(state, now=1012)
    propagate.assert_called_once()
    assert recovered == advance_time(state, now=1012)
    assert recovered.jobs["left"].status is JobStatus.TIMED_OUT
    assert recovered.jobs["join"].status is JobStatus.SKIPPED
    assert recovered.status is PipelineStatus.RUNNING


@pytest.mark.parametrize("now", [1011, 1012])
def test_due_jobs_finish_together_and_skip_descendants(diamond, now):
    jobs = dict(diamond.jobs)
    for name in ("left", "right"):
        jobs[name] = running(jobs[name], 1003, 1011)
    jobs["independent"] = running(jobs["independent"], 1004, 1015)
    state = replace(diamond, jobs=jobs)
    assert advance_time(state, now=1010) is state
    result = advance_time(state, now=now)
    assert result.status is PipelineStatus.RUNNING
    assert result.finished_at is None
    for name in ("left", "right"):
        assert result.jobs[name] == replace(
            jobs[name], status=JobStatus.TIMED_OUT, finished_at=now
        )
        assert result.jobs[name].result_received is False
    for name in ("join", "publish"):
        assert result.jobs[name] == replace(
            jobs[name], status=JobStatus.SKIPPED, finished_at=now
        )
    assert result.jobs["independent"] is jobs["independent"]
    assert advance_time(result, now=now) is result

    final = advance_time(result, now=1015)
    assert final.status is PipelineStatus.FAILED
    assert final.finished_at == 1015
    assert final.jobs["left"].finished_at == now
    assert final.jobs["independent"].status is JobStatus.TIMED_OUT
    assert advance_time(final, now=1120) is final


@pytest.mark.parametrize(("deadline", "now"), [(1120, 1120), (1011, 1125)])
def test_pipeline_expiry_precedes_job_skips(diamond, deadline, now):
    jobs = dict(diamond.jobs)
    jobs["left"] = running(jobs["left"], 1003, deadline)
    state = replace(diamond, jobs=jobs)
    result = advance_time(state, now=now)
    assert result.status is PipelineStatus.TIMED_OUT
    assert result.finished_at == now
    assert result.jobs["root"] is jobs["root"]
    assert result.jobs["left"] == replace(
        jobs["left"], status=JobStatus.TIMED_OUT, finished_at=now
    )
    for name in ("right", "join", "publish", "independent"):
        assert result.jobs[name] == replace(
            jobs[name],
            status=JobStatus.CANCELLED,
            error="pipeline_timeout",
            finished_at=now,
        )
    assert reconcile_execution(state, now=now) == result
    assert advance_time(result, now=now) is result


def test_only_recovery_releases_pending_work_without_due_deadlines():
    state = execution(SOURCE)
    jobs = dict(state.jobs)
    jobs["root"] = succeeded(running(jobs["root"], 1001), 1002)
    state = replace(state, status=PipelineStatus.RUNNING, jobs=jobs)
    assert advance_time(state, now=1005) is state
    recovered = reconcile_execution(state, now=1005)
    for name in ("left", "right"):
        assert recovered.jobs[name] == replace(
            jobs[name], status=JobStatus.QUEUED, queued_at=1005
        )
    assert reconcile_execution(recovered, now=1006) == recovered


def test_recovery_finalizes_completed_jobs_without_due_deadlines():
    state = execution(TWO_JOBS)
    jobs = {
        name: succeeded(running(job, 1001), 1002)
        for name, job in state.jobs.items()
    }
    state = replace(state, status=PipelineStatus.RUNNING, jobs=jobs)
    assert advance_time(state, now=1005) is state
    assert reconcile_execution(state, now=1005) == replace(
        state, status=PipelineStatus.SUCCESS, finished_at=1005
    )
