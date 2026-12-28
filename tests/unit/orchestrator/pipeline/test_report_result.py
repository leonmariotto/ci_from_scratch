from dataclasses import replace
from unittest.mock import patch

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

RUNNER = RunnerId(1)
OTHER = RunnerId(2)
SUCCESS = JobResult(outcome=JobStatus.SUCCESS, exit_code=0)
TIMEOUT = JobResult(outcome=JobStatus.TIMED_OUT)
FAILURE = JobResult(
    outcome=JobStatus.FAILED,
    failure_reason=FailureReason.ARTIFACT_ERROR,
    exit_code=0,
    error="  private diagnostic\n",
)
SOURCE = """
jobs:
  A:
    image: alpine
    commands: []
    triggers: [push]
    timeout: 10
    artifacts: {paths: [out], expire_in: 1h}
  C: {image: alpine, commands: [], triggers: [push], needs: [A], timeout: 10}
"""


@pytest.fixture
def running() -> PipelineExecution:
    revision = TriggerRevision(
        "https://example.org/project",
        "a" * 40,
        "refs/heads/main",
        TriggerKind.PUSH,
    )
    initial = initialize_pipeline(
        revision, SOURCE, created_at=1000, default_timeout_seconds=120
    )
    return claim_job(start_execution(initial), "A", RUNNER, now=1001).state


@pytest.mark.parametrize(
    ("outcome", "reason", "valid_codes"),
    [
        (JobStatus.SUCCESS, None, (0,)),
        (JobStatus.TIMED_OUT, None, (None, 0, 1, 2**32 - 1)),
        (JobStatus.FAILED, FailureReason.EXECUTOR_FAILED, (1, 2**32 - 1)),
        (JobStatus.FAILED, FailureReason.SOURCE_FETCH_ERROR, (None,)),
        (JobStatus.FAILED, FailureReason.DEPENDENCY_ERROR, (None,)),
        (
            JobStatus.FAILED,
            FailureReason.INTERNAL_ERROR,
            (None, 0, 1, 2**32 - 1),
        ),
        (
            JobStatus.FAILED,
            FailureReason.BACKEND_ERROR,
            (None, 0, 1, 2**32 - 1),
        ),
        (
            JobStatus.FAILED,
            FailureReason.ARTIFACT_ERROR,
            (None, 0, 1, 2**32 - 1),
        ),
        (JobStatus.FAILED, None, ()),
        (JobStatus.SUCCESS, FailureReason.INTERNAL_ERROR, ()),
        (JobStatus.TIMED_OUT, FailureReason.EXECUTOR_FAILED, ()),
        (JobStatus.CANCELLED, None, ()),
    ],
)
@pytest.mark.parametrize("code", [None, -1, 0, 1, 2**32 - 1, 2**32])
def test_result_combinations(outcome, reason, valid_codes, code):
    result = JobResult(outcome=outcome, failure_reason=reason, exit_code=code)
    assert result.is_valid() is (code in valid_codes)


@pytest.mark.parametrize("invalid", [False, True, 0.0, "0"])
def test_exit_code_requires_integer(invalid):
    assert not JobResult(
        outcome=JobStatus.TIMED_OUT, exit_code=invalid
    ).is_valid()


@pytest.mark.parametrize(
    ("name", "runner", "report", "decision"),
    [
        ("missing", RUNNER, SUCCESS, CommandDecision.UNKNOWN_JOB),
        ("C", RUNNER, SUCCESS, CommandDecision.STATE_CONFLICT),
        ("A", OTHER, SUCCESS, CommandDecision.WRONG_RUNNER),
        (
            "A",
            RUNNER,
            JobResult(outcome=JobStatus.SUCCESS),
            CommandDecision.INVALID_RESULT,
        ),
    ],
)
def test_rejected_reports_leave_job_open(
    running, name, runner, report, decision
):
    result = report_result(
        running, name, runner, report, outputs_available=True, now=1005
    )
    assert result.decision is decision
    assert result.state is running


def test_missing_outputs_then_success_and_retry(running):
    rejected = report_result(
        running, "A", RUNNER, SUCCESS, outputs_available=False, now=1004
    )
    assert rejected.decision is CommandDecision.MISSING_OUTPUTS
    assert rejected.state is running
    accepted, decision = report_result(
        rejected.state, "A", RUNNER, SUCCESS, outputs_available=True, now=1005
    )
    assert decision is CommandDecision.ACCEPTED
    assert accepted.jobs["A"] == replace(
        running.jobs["A"],
        status=JobStatus.SUCCESS,
        exit_code=0,
        finished_at=1005,
        result_received=True,
    )
    assert accepted.jobs["C"] == replace(
        running.jobs["C"], status=JobStatus.QUEUED, queued_at=1005
    )
    assert accepted.status is PipelineStatus.RUNNING
    with patch(
        "orchestrator.pipeline.transitions.propagate_dependencies"
    ) as propagate:
        retry = report_result(
            accepted, "A", RUNNER, SUCCESS, outputs_available=False, now=1012
        )
    propagate.assert_not_called()
    assert retry.decision is CommandDecision.IDENTICAL_RETRY
    assert retry.state is accepted


def test_runner_timeout_and_explicit_null_retry(running):
    state, decision = report_result(
        running, "A", RUNNER, TIMEOUT, outputs_available=False, now=1005
    )
    assert decision is CommandDecision.ACCEPTED
    assert state.jobs["A"].status is JobStatus.TIMED_OUT
    assert state.jobs["A"].result_received
    assert state.jobs["C"].status is JobStatus.SKIPPED
    assert state.status is PipelineStatus.FAILED
    assert state.finished_at == 1005
    explicit = JobResult(
        outcome=JobStatus.TIMED_OUT,
        failure_reason=None,
        exit_code=None,
        error=None,
    )
    retry = report_result(
        state, "A", RUNNER, explicit, outputs_available=False, now=1200
    )
    assert retry.decision is CommandDecision.IDENTICAL_RETRY
    assert retry.state is state


@pytest.mark.parametrize("now", [1011, 1120])
def test_first_report_at_deadline_cannot_claim_timeout(running, now):
    state, decision = report_result(
        running, "A", RUNNER, TIMEOUT, outputs_available=True, now=now
    )
    assert decision is CommandDecision.STATE_CONFLICT
    assert state == advance_time(running, now=now)
    assert not state.jobs["A"].result_received


def test_cancelled_assignment_rejects_late_result(running):
    cancelled, decision = cancel_pipeline(running, now=1004)
    assert decision is CommandDecision.ACCEPTED
    result = report_result(
        cancelled, "A", RUNNER, SUCCESS, outputs_available=True, now=1005
    )
    assert result.decision is CommandDecision.STATE_CONFLICT
    assert result.state is cancelled


@pytest.mark.parametrize(
    ("report", "runner", "expected"),
    [
        (FAILURE, OTHER, CommandDecision.WRONG_RUNNER),
        (FAILURE, RUNNER, CommandDecision.IDENTICAL_RETRY),
        (
            replace(FAILURE, failure_reason=FailureReason.INTERNAL_ERROR),
            RUNNER,
            CommandDecision.RESULT_CONFLICT,
        ),
        (
            replace(FAILURE, exit_code=1),
            RUNNER,
            CommandDecision.RESULT_CONFLICT,
        ),
        (
            replace(FAILURE, error="private diagnostic"),
            RUNNER,
            CommandDecision.RESULT_CONFLICT,
        ),
    ],
)
def test_retry_preserves_original_failure(running, report, runner, expected):
    state, decision = report_result(
        running, "A", RUNNER, FAILURE, outputs_available=False, now=1005
    )
    assert decision is CommandDecision.ACCEPTED
    assert state.jobs["A"] == replace(
        running.jobs["A"],
        status=JobStatus.FAILED,
        failure_reason=FailureReason.ARTIFACT_ERROR,
        exit_code=0,
        error="  private diagnostic\n",
        result_received=True,
        finished_at=1005,
    )
    assert "private diagnostic" not in repr(FAILURE)
    assert state.status is PipelineStatus.FAILED
    retry = report_result(
        state, "A", runner, report, outputs_available=False, now=1007
    )
    assert retry.decision is expected
    assert retry.state is state


def test_retry_with_different_outcome_is_a_conflict(running):
    state, _ = report_result(
        running, "A", RUNNER, SUCCESS, outputs_available=True, now=1005
    )
    retry = report_result(
        state,
        "A",
        RUNNER,
        replace(SUCCESS, outcome=JobStatus.TIMED_OUT),
        outputs_available=True,
        now=1006,
    )
    assert retry.decision is CommandDecision.RESULT_CONFLICT
    assert retry.state is state


def test_retry_still_expires_another_job(running):
    state, _ = report_result(
        running, "A", RUNNER, SUCCESS, outputs_available=True, now=1005
    )
    state, _ = claim_job(state, "C", OTHER, now=1006)
    retry = report_result(
        state, "A", RUNNER, SUCCESS, outputs_available=False, now=1016
    )
    assert retry.decision is CommandDecision.IDENTICAL_RETRY
    assert retry.state == advance_time(state, now=1016)
    assert retry.state.jobs["C"].status is JobStatus.TIMED_OUT
    assert retry.state.jobs["A"] is state.jobs["A"]


def test_successful_pipeline_preserves_results_after_deadlines(running):
    state, _ = report_result(
        running, "A", RUNNER, SUCCESS, outputs_available=True, now=1005
    )
    state, _ = claim_job(state, "C", OTHER, now=1006)
    finished, decision = report_result(
        state, "C", OTHER, SUCCESS, outputs_available=True, now=1015
    )
    assert decision is CommandDecision.ACCEPTED
    assert finished.status is PipelineStatus.SUCCESS
    assert finished.finished_at == 1015
    retry = report_result(
        finished, "A", RUNNER, SUCCESS, outputs_available=False, now=1200
    )
    assert retry.decision is CommandDecision.IDENTICAL_RETRY
    assert retry.state is finished
