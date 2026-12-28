from dataclasses import replace

import pytest

from orchestrator.pipeline import (
    CommandDecision,
    FailureReason,
    JobResult,
    JobStatus,
    PipelineExecution,
    PipelineStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
    advance_time,
    cancel_pipeline,
    claim_job,
    initialize_pipeline,
    report_result,
    start_execution,
)

SOURCE = """
jobs:
  A: {image: alpine, commands: [], triggers: [push], timeout: 10}
  B: {image: alpine, commands: [], triggers: [push]}
  C: {image: alpine, commands: [], triggers: [push], needs: [A]}
  D: {image: alpine, commands: [], triggers: []}
"""
SUCCESS = JobResult(outcome=JobStatus.SUCCESS, exit_code=0)
FAILURE = JobResult(
    outcome=JobStatus.FAILED,
    failure_reason=FailureReason.EXECUTOR_FAILED,
    exit_code=1,
)


@pytest.fixture
def queued() -> PipelineExecution:
    revision = TriggerRevision(
        "https://example.org/project",
        "a" * 40,
        "refs/heads/main",
        TriggerKind.PUSH,
    )
    return start_execution(
        initialize_pipeline(
            revision, SOURCE, created_at=1000, default_timeout_seconds=120
        )
    )


@pytest.fixture
def running(queued: PipelineExecution) -> PipelineExecution:
    return claim_job(queued, "A", RunnerId(1), now=1001).state


@pytest.mark.parametrize("claimed", [False, True])
def test_cancel_outstanding_jobs_once(queued, running, claimed):
    state = running if claimed else queued
    cancelled, decision = cancel_pipeline(state, now=1005)
    assert decision is CommandDecision.ACCEPTED
    assert cancelled.status is PipelineStatus.CANCELLED
    assert cancelled.cancel_requested_at == cancelled.finished_at == 1005
    assert state.cancel_requested_at is None
    for name in ("A", "B", "C"):
        assert cancelled.jobs[name] == replace(
            state.jobs[name], status=JobStatus.CANCELLED, finished_at=1005
        )
    assert cancelled.jobs["D"] is state.jobs["D"]
    retry = cancel_pipeline(cancelled, now=1006)
    assert retry.decision is CommandDecision.STATE_CONFLICT
    assert retry.state is cancelled
    assert advance_time(cancelled, now=1120) is cancelled


@pytest.mark.parametrize(
    ("report", "expected"),
    [(SUCCESS, PipelineStatus.CANCELLED), (FAILURE, PipelineStatus.FAILED)],
)
def test_cancel_preserves_completed_branch(running, report, expected):
    state, _ = claim_job(running, "B", RunnerId(2), now=1002)
    state, _ = report_result(
        state, "A", RunnerId(1), report, outputs_available=True, now=1004
    )
    result, decision = cancel_pipeline(state, now=1005)
    assert decision is CommandDecision.ACCEPTED
    assert result.status is expected
    assert result.cancel_requested_at == result.finished_at == 1005
    assert result.jobs["A"] is state.jobs["A"]
    assert result.jobs["B"] == replace(
        state.jobs["B"], status=JobStatus.CANCELLED, finished_at=1005
    )
    if report == FAILURE:
        assert result.jobs["C"] is state.jobs["C"]
        assert result.jobs["C"].status is JobStatus.SKIPPED
    else:
        assert result.jobs["C"].status is JobStatus.CANCELLED


def test_job_expiry_leaves_independent_work_to_cancel(running):
    result, decision = cancel_pipeline(running, now=1011)
    assert decision is CommandDecision.ACCEPTED
    assert result.status is PipelineStatus.FAILED
    assert result.cancel_requested_at == result.finished_at == 1011
    assert result.jobs["A"].status is JobStatus.TIMED_OUT
    assert result.jobs["C"].status is JobStatus.SKIPPED
    assert result.jobs["B"].status is JobStatus.CANCELLED


def test_job_expiry_finishes_pipeline_before_cancellation(running):
    state, _ = claim_job(running, "B", RunnerId(2), now=1002)
    state, _ = report_result(
        state, "B", RunnerId(2), SUCCESS, outputs_available=True, now=1003
    )
    result, decision = cancel_pipeline(state, now=1011)
    assert decision is CommandDecision.STATE_CONFLICT
    assert result == advance_time(state, now=1011)
    assert result.status is PipelineStatus.FAILED
    assert result.cancel_requested_at is None
    assert (
        cancel_pipeline(result, now=1012).decision
        is CommandDecision.STATE_CONFLICT
    )


def test_pipeline_expiry_rejects_cancellation(running):
    result, decision = cancel_pipeline(running, now=1120)
    assert decision is CommandDecision.STATE_CONFLICT
    assert result == advance_time(running, now=1120)
    assert result.status is PipelineStatus.TIMED_OUT
    assert result.cancel_requested_at is None
    assert result.jobs["C"].error == "pipeline_timeout"
