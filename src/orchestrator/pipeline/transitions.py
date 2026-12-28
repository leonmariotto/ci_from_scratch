"""Pure transition rules for pipeline executions."""

from collections.abc import Mapping
from dataclasses import replace
from types import MappingProxyType

from .dag import DependencyGraph
from .execution import JobExecution
from .status import JobStatus

_BLOCKING_STATUSES = frozenset(
    {JobStatus.FAILED, JobStatus.TIMED_OUT, JobStatus.SKIPPED}
)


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
