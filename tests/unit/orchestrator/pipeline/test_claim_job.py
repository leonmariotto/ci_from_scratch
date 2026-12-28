from dataclasses import replace

import pytest

from orchestrator.pipeline import (
    CommandDecision,
    JobAssignment,
    JobStatus,
    PipelineExecution,
    PipelineStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
    advance_time,
    claim_job,
    initialize_pipeline,
    start_execution,
)

SOURCE = """
jobs:
  A: {image: alpine, commands: [], triggers: [push], timeout: 10}
  B: {image: alpine, commands: [], triggers: [push], timeout: 120}
  C: {image: alpine, commands: [], triggers: [push], needs: [A]}
  D: {image: alpine, commands: [], triggers: []}
"""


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


def test_claim_independent_roots(queued):
    first, decision = claim_job(queued, "A", RunnerId(1), now=1001)
    assert decision is CommandDecision.ACCEPTED
    assert queued.status is PipelineStatus.QUEUED
    assert queued.jobs["A"].assignment is None
    assert first.status is PipelineStatus.RUNNING
    assert first.jobs["A"] == replace(
        queued.jobs["A"],
        status=JobStatus.RUNNING,
        assignment=JobAssignment(
            runner_id=RunnerId(1), claimed_at=1001, deadline=1011
        ),
    )
    second, decision = claim_job(first, "B", RunnerId(2), now=1002)
    assert decision is CommandDecision.ACCEPTED
    assert second.status is PipelineStatus.RUNNING
    assert second.jobs["B"] == replace(
        queued.jobs["B"],
        status=JobStatus.RUNNING,
        assignment=JobAssignment(
            runner_id=RunnerId(2), claimed_at=1002, deadline=1120
        ),
    )
    for name in ("A", "C", "D"):
        assert second.jobs[name] is first.jobs[name]


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("a", CommandDecision.UNKNOWN_JOB),
        ("C", CommandDecision.STATE_CONFLICT),
        ("D", CommandDecision.STATE_CONFLICT),
    ],
)
def test_reject_unknown_pending_and_skipped_jobs(queued, name, expected):
    result = claim_job(queued, name, RunnerId(1), now=1001)
    assert result.decision is expected
    assert result.state is queued


@pytest.mark.parametrize("runner", [RunnerId(1), RunnerId(2)])
def test_competing_claim_preserves_assignment(queued, runner):
    claimed, _ = claim_job(queued, "A", RunnerId(1), now=1001)
    result = claim_job(claimed, "A", runner, now=1006)
    assert result.decision is CommandDecision.STATE_CONFLICT
    assert result.state is claimed


def test_lost_claim_response_does_not_requeue_job(queued):
    claimed, _ = claim_job(queued, "A", RunnerId(1), now=1001)
    expired = advance_time(claimed, now=1011)
    assert expired.jobs["A"].status is JobStatus.TIMED_OUT
    assert expired.jobs["A"].assignment == claimed.jobs["A"].assignment
    assert expired.jobs["A"].result_received is False
    result = claim_job(expired, "A", RunnerId(2), now=1012)
    assert result.decision is CommandDecision.STATE_CONFLICT
    assert result.state is expired


def test_pipeline_deadline_prevents_claim(queued):
    result = claim_job(queued, "A", RunnerId(1), now=1120)
    assert result.decision is CommandDecision.STATE_CONFLICT
    assert result.state == advance_time(queued, now=1120)
    assert result.state.jobs["A"].assignment is None


def test_claim_processes_due_jobs_before_lookup(queued):
    claimed, _ = claim_job(queued, "A", RunnerId(1), now=1001)
    rejected = claim_job(claimed, "missing", RunnerId(2), now=1011)
    assert rejected.decision is CommandDecision.UNKNOWN_JOB
    assert rejected.state == advance_time(claimed, now=1011)

    accepted = claim_job(claimed, "B", RunnerId(2), now=1011)
    assert accepted.decision is CommandDecision.ACCEPTED
    assert accepted.state.jobs["A"].status is JobStatus.TIMED_OUT
    assert accepted.state.jobs["C"].status is JobStatus.SKIPPED
    assert accepted.state.jobs["B"].status is JobStatus.RUNNING


def test_cancelling_pipeline_rejects_queued_job(queued):
    state = replace(
        queued, status=PipelineStatus.CANCELLING, cancel_requested_at=1001
    )
    result = claim_job(state, "A", RunnerId(1), now=1002)
    assert result.decision is CommandDecision.STATE_CONFLICT
    assert result.state is state
