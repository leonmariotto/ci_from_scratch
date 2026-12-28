"""Pure transition rules for pipeline executions."""

from collections.abc import Mapping
from dataclasses import replace
from enum import Enum, auto
from types import MappingProxyType
from typing import NamedTuple

from .dag import DependencyGraph
from .execution import (
    JobAssignment,
    JobExecution,
    JobResult,
    PipelineExecution,
    RunnerId,
)
from .status import JobStatus, PipelineStatus

_ACTIVE_PIPELINES = (PipelineStatus.QUEUED, PipelineStatus.RUNNING)
_ACTIVE_JOBS = frozenset(
    {JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RUNNING}
)
_FAILURE_STATUSES = frozenset({JobStatus.FAILED, JobStatus.TIMED_OUT})
_BLOCKING_STATUSES = _FAILURE_STATUSES | {JobStatus.SKIPPED}


def propagate_dependencies(
    graph: DependencyGraph, jobs: Mapping[str, JobExecution], *, now: int
) -> Mapping[str, JobExecution]:
    """Release ready jobs and propagate skips through pending descendants."""
    updated = dict(jobs)
    for name in graph.topological_order:
        job = updated[name]
        if job.status is not JobStatus.PENDING:
            continue

        parents = {
            updated[parent].status for parent in graph.predecessors[name]
        }
        if not parents.isdisjoint(_BLOCKING_STATUSES):
            updated[name] = replace(
                job, status=JobStatus.SKIPPED, finished_at=now
            )
        elif all(status is JobStatus.SUCCESS for status in parents):
            updated[name] = replace(job, status=JobStatus.QUEUED, queued_at=now)

    return MappingProxyType(updated)


def evaluate_pipeline_outcome(
    state: PipelineExecution, *, now: int, pipeline_expired: bool = False
) -> PipelineExecution:
    """Finish a pipeline after job transitions, using the caller's expiry decision."""
    # An already finished pipeline cannot change its outcome
    if state.status not in (
        PipelineStatus.QUEUED,
        PipelineStatus.RUNNING,
        PipelineStatus.CANCELLING,
    ):
        return state

    # Check if any active job exist, if so, don't change the state
    statuses = {job.status for job in state.jobs.values()}
    if statuses & _ACTIVE_JOBS:
        return state

    # Compute the next state
    if pipeline_expired:
        outcome = PipelineStatus.TIMED_OUT
    elif statuses & _FAILURE_STATUSES or statuses == {JobStatus.SKIPPED}:
        outcome = PipelineStatus.FAILED
    elif state.cancel_requested_at is not None:
        outcome = PipelineStatus.CANCELLED
    else:
        outcome = PipelineStatus.SUCCESS

    # Do a shallow copy of state, changing status and finished_at.
    return replace(state, status=outcome, finished_at=now)


def _expire_pipeline(state: PipelineExecution, now: int) -> PipelineExecution:
    jobs = dict(state.jobs)
    for name, job in state.jobs.items():
        if job.status in (JobStatus.PENDING, JobStatus.QUEUED):
            jobs[name] = replace(
                job,
                status=JobStatus.CANCELLED,
                error="pipeline_timeout",
                finished_at=now,
            )
        elif job.status is JobStatus.RUNNING:
            jobs[name] = replace(
                job, status=JobStatus.TIMED_OUT, finished_at=now
            )

    return evaluate_pipeline_outcome(
        replace(state, jobs=jobs), now=now, pipeline_expired=True
    )


def _reconcile_jobs(state: PipelineExecution, *, now: int) -> PipelineExecution:
    jobs = propagate_dependencies(state.graph, state.jobs, now=now)
    return evaluate_pipeline_outcome(replace(state, jobs=jobs), now=now)


def advance_time(state: PipelineExecution, *, now: int) -> PipelineExecution:
    """Return the original snapshot if no deadline fires, else a resolved one."""
    if state.status not in _ACTIVE_PIPELINES:
        return state
    if now >= state.deadline:
        return _expire_pipeline(state, now)

    expired = {
        name: replace(job, status=JobStatus.TIMED_OUT, finished_at=now)
        for name, job in state.jobs.items()
        if job.status is JobStatus.RUNNING
        and job.assignment is not None
        and now >= job.assignment.deadline
    }
    if not expired:
        return state

    return _reconcile_jobs(
        replace(state, jobs={**state.jobs, **expired}), now=now
    )


def reconcile_execution(
    state: PipelineExecution, *, now: int
) -> PipelineExecution:
    """Recover a stored execution, checking dependencies even if nothing expired."""
    advanced = advance_time(state, now=now)
    if advanced is not state or state.status not in _ACTIVE_PIPELINES:
        return advanced
    return _reconcile_jobs(state, now=now)


class CommandDecision(Enum):
    ACCEPTED = auto()
    UNKNOWN_JOB = auto()
    STATE_CONFLICT = auto()
    INVALID_RESULT = auto()
    WRONG_RUNNER = auto()
    MISSING_OUTPUTS = auto()
    IDENTICAL_RETRY = auto()
    RESULT_CONFLICT = auto()


class CommandResult(NamedTuple):
    """The snapshot includes any due timeouts even when the command fails."""

    state: PipelineExecution
    decision: CommandDecision


def claim_job(
    state: PipelineExecution, name: str, runner_id: RunnerId, *, now: int
) -> CommandResult:
    """Assign a caller-selected queued job once, after processing deadlines."""
    state = advance_time(state, now=now)
    job = state.jobs.get(name)
    if job is None:
        return CommandResult(state, CommandDecision.UNKNOWN_JOB)
    if (
        state.status not in _ACTIVE_PIPELINES
        or job.status is not JobStatus.QUEUED
        or job.assignment is not None
    ):
        return CommandResult(state, CommandDecision.STATE_CONFLICT)

    assignment = JobAssignment(
        runner_id=runner_id,
        claimed_at=now,
        deadline=min(now + job.timeout_seconds, state.deadline),
    )
    claimed = replace(job, status=JobStatus.RUNNING, assignment=assignment)
    updated = replace(
        state, status=PipelineStatus.RUNNING, jobs={**state.jobs, name: claimed}
    )
    return CommandResult(updated, CommandDecision.ACCEPTED)


def report_result(
    state: PipelineExecution,
    name: str,
    runner_id: RunnerId,
    result: JobResult,
    *,
    outputs_available: bool,
    now: int,
) -> CommandResult:
    """Record a first result or acknowledge an exact retry by the assignee."""
    state = advance_time(state, now=now)
    job = state.jobs.get(name)
    if job is None:
        return CommandResult(state, CommandDecision.UNKNOWN_JOB)
    if not result.is_valid():
        return CommandResult(state, CommandDecision.INVALID_RESULT)
    if job.assignment is None:
        return CommandResult(state, CommandDecision.STATE_CONFLICT)
    if job.assignment.runner_id != runner_id:
        return CommandResult(state, CommandDecision.WRONG_RUNNER)

    if job.result_received:
        original = JobResult(
            outcome=job.status,
            failure_reason=job.failure_reason,
            exit_code=job.exit_code,
            error=job.error,
        )
        decision = (
            CommandDecision.IDENTICAL_RETRY
            if result == original
            else CommandDecision.RESULT_CONFLICT
        )
        return CommandResult(state, decision)

    if (
        state.status is not PipelineStatus.RUNNING
        or job.status is not JobStatus.RUNNING
    ):
        return CommandResult(state, CommandDecision.STATE_CONFLICT)
    if result.outcome is JobStatus.SUCCESS and not outputs_available:
        return CommandResult(state, CommandDecision.MISSING_OUTPUTS)

    finished = replace(
        job,
        status=result.outcome,
        failure_reason=result.failure_reason,
        exit_code=result.exit_code,
        error=result.error,
        result_received=True,
        finished_at=now,
    )
    updated = replace(state, jobs={**state.jobs, name: finished})
    return CommandResult(
        _reconcile_jobs(updated, now=now), CommandDecision.ACCEPTED
    )


def cancel_pipeline(state: PipelineExecution, *, now: int) -> CommandResult:
    """Cancel all outstanding work after applying deadlines at the same time."""
    state = advance_time(state, now=now)
    if state.status not in _ACTIVE_PIPELINES:
        return CommandResult(state, CommandDecision.STATE_CONFLICT)

    jobs = dict(state.jobs)
    for name, job in state.jobs.items():
        if job.status in _ACTIVE_JOBS:
            jobs[name] = replace(
                job, status=JobStatus.CANCELLED, finished_at=now
            )

    cancelling = replace(
        state,
        status=PipelineStatus.CANCELLING,
        cancel_requested_at=now,
        jobs=jobs,
    )
    return CommandResult(
        evaluate_pipeline_outcome(cancelling, now=now), CommandDecision.ACCEPTED
    )
