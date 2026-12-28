"""Immutable status views without source YAML or resolved job configuration.
This is the part exposed via REST API (read models, or Data Transfer Objects).
"""

from collections.abc import Mapping
from dataclasses import dataclass

from orchestrator.pipeline import (
    FailureReason,
    JobStatus,
    PipelineStatus,
    RunnerId,
)

from .repository import (
    CorruptExecutionError,
    JobId,
    PipelineId,
    StoredExecution,
)


@dataclass(frozen=True, slots=True)
class RepositoryRevision:
    url: str
    commit: str


@dataclass(frozen=True, slots=True)
class RunnerSummary:
    runner_id: RunnerId
    name: str


@dataclass(frozen=True, slots=True)
class JobSnapshot:
    job_id: JobId
    pipeline_id: PipelineId
    repository: RepositoryRevision
    ref: str
    name: str
    status: JobStatus
    failure_reason: FailureReason | None
    exit_code: int | None
    runner: RunnerSummary | None


@dataclass(frozen=True, slots=True)
class PipelineSnapshot:
    pipeline_id: PipelineId
    repository: RepositoryRevision
    ref: str
    status: PipelineStatus
    deadline: int
    validation_error: str | None
    jobs: tuple[JobSnapshot, ...]


def build_snapshot(
    stored: StoredExecution, runner_names: Mapping[RunnerId, str]
) -> PipelineSnapshot:
    state = stored.execution
    revision = state.revision
    repository = RepositoryRevision(
        revision.repository_url, revision.commit_sha
    )
    jobs: list[JobSnapshot] = []
    for name, job in state.jobs.items():
        runner = None
        if job.assignment is not None:
            runner_id = job.assignment.runner_id
            if runner_id not in runner_names:
                raise CorruptExecutionError("Missing assigned runner")
            runner = RunnerSummary(runner_id, runner_names[runner_id])
        jobs.append(
            JobSnapshot(
                job_id=stored.job_ids[name],
                pipeline_id=stored.pipeline_id,
                repository=repository,
                ref=revision.ref,
                name=name,
                status=job.status,
                failure_reason=job.failure_reason,
                exit_code=job.exit_code,
                runner=runner,
            )
        )
    return PipelineSnapshot(
        pipeline_id=stored.pipeline_id,
        repository=repository,
        ref=revision.ref,
        status=state.status,
        deadline=state.deadline,
        validation_error=state.validation_error,
        jobs=tuple(jobs),
    )
