"""Read-only selection within the caller's claim transaction."""

from collections.abc import Iterable
from dataclasses import dataclass, field

from .repository import (
    CorruptExecutionError,
    JobId,
    PipelineId,
    QueuedJob,
    StoredExecution,
)
from .snapshots import RepositoryRevision


def first_compatible(
    candidates: Iterable[QueuedJob], registered_tags: tuple[str, ...]
) -> QueuedJob | None:
    """Keep FIFO order and stop as soon as all required tags are present."""
    capabilities = frozenset(registered_tags)
    for candidate in candidates:
        if capabilities.issuperset(candidate.tags):
            return candidate
    return None


@dataclass(frozen=True, slots=True)
class ArtifactSpec:
    paths: tuple[str, ...]
    expire_in: str


@dataclass(frozen=True, slots=True)
class Dependency:
    job_id: JobId
    name: str
    artifacts_required: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class JobSpecification:
    job_id: JobId
    pipeline_id: PipelineId
    name: str
    deadline: int
    repository: RepositoryRevision = field(repr=False)
    image: str = field(repr=False)
    commands: tuple[str, ...] = field(repr=False)
    env: tuple[str, ...] = field(repr=False)
    artifacts: ArtifactSpec | None = field(repr=False)
    dependencies: tuple[Dependency, ...]


def build_specification(stored: StoredExecution, name: str) -> JobSpecification:
    """Resolve the runner payload from the saved assignment and direct inputs."""
    jobs = stored.execution.jobs
    job = jobs[name]
    if job.assignment is None:
        raise CorruptExecutionError("Accepted claim has no assignment")
    revision = stored.execution.revision
    artifacts = job.artifacts
    return JobSpecification(
        job_id=stored.job_ids[name],
        pipeline_id=stored.pipeline_id,
        name=name,
        deadline=job.assignment.deadline,
        repository=RepositoryRevision(
            revision.repository_url, revision.commit_sha
        ),
        image=job.image,
        commands=job.commands,
        env=job.env,
        artifacts=ArtifactSpec(artifacts.paths, artifacts.expire_in)
        if artifacts
        else None,
        dependencies=tuple(
            Dependency(
                stored.job_ids[parent],
                parent,
                jobs[parent].artifacts is not None,
            )
            for parent in job.needs
        ),
    )
