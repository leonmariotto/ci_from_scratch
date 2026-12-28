"""Replay complete pipelines using only public domain operations."""

import pytest

from orchestrator.pipeline import (
    CommandDecision,
    CommandResult,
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
timeout: 120
jobs:
  A: {image: alpine, commands: [], triggers: [push], timeout: 10}
  B: {image: alpine, commands: [], triggers: [push], timeout: 120}
  C: {image: alpine, commands: [], triggers: [push], timeout: 120, needs: [A, B]}
  D: {image: alpine, commands: [], triggers: [push], timeout: 120, needs: [C]}
"""
RUNNERS = {
    "A": RunnerId(1),
    "B": RunnerId(2),
    "C": RunnerId(1),
    "D": RunnerId(2),
}
SUCCESS = JobResult(outcome=JobStatus.SUCCESS, exit_code=0)
TIMEOUT = JobResult(outcome=JobStatus.TIMED_OUT)


def start_roots() -> tuple[PipelineExecution, CommandResult, CommandResult]:
    revision = TriggerRevision(
        "https://example.org/project",
        "a" * 40,
        "refs/heads/main",
        TriggerKind.PUSH,
    )
    initial = initialize_pipeline(
        revision, SOURCE, created_at=1000, default_timeout_seconds=600
    )
    queued = start_execution(initial)
    first = claim_job(queued, "A", RUNNERS["A"], now=1001)
    second = claim_job(first.state, "B", RUNNERS["B"], now=1002)
    assert first.decision is second.decision is CommandDecision.ACCEPTED
    assert queued.status is PipelineStatus.QUEUED
    assert queued.deadline == 1120
    assert first.state.jobs["B"].status is JobStatus.QUEUED
    for name, deadline in (("A", 1011), ("B", 1120)):
        job = second.state.jobs[name]
        assert job.status is JobStatus.RUNNING
        assert job.assignment and job.assignment.deadline == deadline
    return queued, first, second


def report(
    state: PipelineExecution, name: str, now: int, result: JobResult = SUCCESS
) -> CommandResult:
    return report_result(
        state, name, RUNNERS[name], result, outputs_available=True, now=now
    )


def successful_chain(state):
    a = report(state, "A", 1005)
    retry = report(a.state, "A", 1006)
    assert retry.decision is CommandDecision.IDENTICAL_RETRY
    assert retry.state == a.state
    assert retry.state.jobs["A"].finished_at == 1005
    assert retry.state.jobs["C"].status is JobStatus.PENDING

    b = report(retry.state, "B", 1007)
    assert b.state.jobs["C"].queued_at == 1007
    assert b.state.jobs["D"].status is JobStatus.PENDING
    c = claim_job(b.state, "C", RUNNERS["C"], now=1008)
    done_c = report(c.state, "C", 1009)
    assert done_c.state.jobs["D"].queued_at == 1009
    d = claim_job(done_c.state, "D", RUNNERS["D"], now=1010)
    done_d = report(d.state, "D", 1011)
    for command in (a, b, c, done_c, d, done_d):
        assert command.decision is CommandDecision.ACCEPTED
    assert all(
        job.result_received and job.status is JobStatus.SUCCESS
        for job in done_d.state.jobs.values()
    )
    return a, retry, b, c, done_c, d, done_d


def orchestrator_timeout(state):
    expired = advance_time(state, now=1011)
    assert expired.jobs["A"].status is JobStatus.TIMED_OUT
    assert not expired.jobs["A"].result_received
    late = report(expired, "A", 1011, TIMEOUT)
    assert late.decision is CommandDecision.STATE_CONFLICT
    assert late.state == expired
    b = report(late.state, "B", 1012)
    assert b.decision is CommandDecision.ACCEPTED
    assert b.state.jobs["B"].status is JobStatus.SUCCESS
    for name in ("C", "D"):
        assert b.state.jobs[name].status is JobStatus.SKIPPED
        assert b.state.jobs[name].finished_at == 1011
    return expired, late, b


def runner_timeout(state):
    a = report(state, "A", 1005, TIMEOUT)
    assert a.decision is CommandDecision.ACCEPTED
    assert a.state.jobs["A"].result_received
    retry = report(a.state, "A", 1011, TIMEOUT)
    assert retry.decision is CommandDecision.IDENTICAL_RETRY
    assert retry.state == a.state
    cancelled = cancel_pipeline(retry.state, now=1012)
    assert cancelled.decision is CommandDecision.ACCEPTED
    assert cancelled.state.cancel_requested_at == 1012
    assert cancelled.state.jobs["B"].status is JobStatus.CANCELLED
    for name in ("C", "D"):
        assert cancelled.state.jobs[name].status is JobStatus.SKIPPED
        assert cancelled.state.jobs[name].finished_at == 1005
    return a, retry, cancelled


def early_cancellation(state):
    cancelled = cancel_pipeline(state, now=1005)
    assert cancelled.decision is CommandDecision.ACCEPTED
    assert cancelled.state.cancel_requested_at == 1005
    for job in cancelled.state.jobs.values():
        assert job.status is JobStatus.CANCELLED
        assert job.finished_at == 1005
        assert not job.result_received
    late = report(cancelled.state, "A", 1006)
    assert late.decision is CommandDecision.STATE_CONFLICT
    assert late.state == cancelled.state
    return cancelled, late


def pipeline_timeout(state):
    a = report(state, "A", 1005)
    assert a.decision is CommandDecision.ACCEPTED
    rejected = cancel_pipeline(a.state, now=1120)
    assert rejected.decision is CommandDecision.STATE_CONFLICT
    final = rejected.state
    assert final.cancel_requested_at is None
    assert final.jobs["A"] == a.state.jobs["A"]
    assert final.jobs["B"].status is JobStatus.TIMED_OUT
    assert not final.jobs["B"].result_received
    for name in ("C", "D"):
        assert final.jobs[name].status is JobStatus.CANCELLED
        assert final.jobs[name].error == "pipeline_timeout"
    return a, rejected


@pytest.mark.parametrize(
    ("scenario", "expected", "finished_at"),
    [
        (successful_chain, PipelineStatus.SUCCESS, 1011),
        (orchestrator_timeout, PipelineStatus.FAILED, 1012),
        (runner_timeout, PipelineStatus.FAILED, 1012),
        (early_cancellation, PipelineStatus.CANCELLED, 1005),
        (pipeline_timeout, PipelineStatus.TIMED_OUT, 1120),
    ],
)
def test_deterministic_lifecycle(scenario, expected, finished_at):
    prefix = start_roots()
    state = prefix[-1].state
    trace = scenario(state)
    assert prefix == start_roots()
    assert scenario(state) == trace
    final = trace[-1].state
    assert final.status is expected
    assert final.finished_at == finished_at
    assert advance_time(final, now=1200) == final
