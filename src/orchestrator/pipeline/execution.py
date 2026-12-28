"""Immutable runtime snapshots for the orchestrator pipeline lifecycle."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import NewType

from .dag import DependencyGraph
from .initialization import InitialPipeline, JobConfig, TriggerRevision
from .status import JobStatus, PipelineStatus

RunnerId = NewType("RunnerId", int)


class FailureReason(StrEnum):
    EXECUTOR_FAILED = "EXECUTOR_FAILED"
    INTERNAL_ERROR = "INTERNAL_ERROR"
    BACKEND_ERROR = "BACKEND_ERROR"
    SOURCE_FETCH_ERROR = "SOURCE_FETCH_ERROR"
    DEPENDENCY_ERROR = "DEPENDENCY_ERROR"
    ARTIFACT_ERROR = "ARTIFACT_ERROR"


@dataclass(frozen=True, slots=True, kw_only=True)
class JobAssignment:
    runner_id: RunnerId
    claimed_at: int
    deadline: int


@dataclass(frozen=True, slots=True, kw_only=True)
class JobExecution(JobConfig):
    status: JobStatus
    queued_at: int | None
    finished_at: int | None
    assignment: JobAssignment | None = None
    result_received: bool = False
    failure_reason: FailureReason | None = None
    exit_code: int | None = None
    error: str | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class PipelineExecution:
    revision: TriggerRevision = field(repr=False)
    source: str = field(repr=False)
    status: PipelineStatus
    validation_error: str | None = field(repr=False)
    created_at: int
    timeout_seconds: int
    deadline: int
    finished_at: int | None
    jobs: Mapping[str, JobExecution]
    graph: DependencyGraph
    cancel_requested_at: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "jobs", MappingProxyType(dict(self.jobs)))


def start_execution(initial: InitialPipeline) -> PipelineExecution:
    """Carry the initialization decisions forward without checking deadlines."""
    jobs = {
        name: JobExecution(
            name=job.name,
            image=job.image,
            commands=job.commands,
            triggers=job.triggers,
            needs=job.needs,
            tags=job.tags,
            env=job.env,
            artifacts=job.artifacts,
            timeout_seconds=job.timeout_seconds,
            status=job.status,
            queued_at=job.queued_at,
            finished_at=job.finished_at,
        )
        for name, job in initial.jobs.items()
    }
    return PipelineExecution(
        revision=initial.revision,
        source=initial.source,
        status=initial.status,
        validation_error=initial.validation_error,
        created_at=initial.created_at,
        timeout_seconds=initial.timeout_seconds,
        deadline=initial.deadline,
        finished_at=initial.finished_at,
        jobs=jobs,
        graph=initial.graph,
    )
