"""Pure transition rules for pipeline executions."""

from collections.abc import Mapping
from dataclasses import replace
from types import MappingProxyType

from .dag import DependencyGraph
from .execution import JobExecution, PipelineExecution
from .status import JobStatus, PipelineStatus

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
    if statuses & {JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RUNNING}:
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
