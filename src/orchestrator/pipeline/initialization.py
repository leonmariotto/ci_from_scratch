"""In-memory pipeline state before persistence or execution."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal, cast

from pydantic import TypeAdapter, ValidationError

from .dag import DependencyGraph
from .eligibility import JobEligibility, TriggerKind, evaluate_eligibility
from .errors import (
    DuplicateKeyError,
    PipelineGraphError,
    PipelineSchemaError,
    PipelineSyntaxError,
    PipelineValidationError,
)
from .loader import load_pipeline
from .parser import validate_document
from .schema import JobDefinition, Timeout
from .status import (
    InitialJobStatus,
    InitialPipelineStatus,
    JobStatus,
    PipelineStatus,
)


@dataclass(frozen=True, slots=True)
class TriggerRevision:
    repository_url: str
    commit_sha: str
    ref: str
    trigger_kind: TriggerKind


@dataclass(frozen=True, slots=True, repr=False)
class InitialArtifacts:
    paths: tuple[str, ...]
    expire_in: str
    expire_in_seconds: int


@dataclass(frozen=True, slots=True, kw_only=True)
class JobConfig:
    name: str
    image: str = field(repr=False)
    commands: tuple[str, ...] = field(repr=False)
    triggers: tuple[Literal["push"], ...] = field(repr=False)
    needs: tuple[str, ...] = field(repr=False)
    tags: tuple[str, ...] = field(repr=False)
    env: tuple[str, ...] = field(repr=False)
    artifacts: InitialArtifacts | None = field(repr=False)
    timeout_seconds: int


@dataclass(frozen=True, slots=True, kw_only=True)
class InitialJob(JobConfig):
    status: InitialJobStatus
    queued_at: int | None
    finished_at: int | None


@dataclass(frozen=True, slots=True, kw_only=True)
class InitialPipeline:
    revision: TriggerRevision
    source: str = field(repr=False)
    status: InitialPipelineStatus
    validation_error: str | None
    created_at: int
    timeout_seconds: int
    deadline: int
    finished_at: int | None
    jobs: Mapping[str, InitialJob]
    graph: DependencyGraph

    def __post_init__(self) -> None:
        object.__setattr__(self, "jobs", MappingProxyType(dict(self.jobs)))


_TIMEOUT: TypeAdapter[int] = TypeAdapter(Timeout)


def validate_timeout(value: object) -> int:
    """Validate a timeout in seconds without coercing other input types."""
    return _TIMEOUT.validate_python(value, strict=True)


def _effective_timeout(data: object, default: int) -> int:
    if isinstance(data, dict) and "timeout" in data:
        value = cast(dict[object, object], data)["timeout"]
        try:
            return validate_timeout(value)
        except ValidationError:
            # Full schema validation still rejects the invalid override.
            return default
    return default


def _diagnostic(error: PipelineValidationError) -> str:
    if isinstance(error, PipelineSyntaxError):
        message = (
            "Duplicate YAML key"
            if isinstance(error, DuplicateKeyError)
            else "Invalid pipeline YAML"
        )
        if error.line is not None:
            message += f" at line {error.line}, column {error.column}"
        return message
    if isinstance(error, PipelineGraphError):
        return "Invalid dependency graph"
    if isinstance(error, PipelineSchemaError):
        return "Invalid pipeline schema"
    return "Invalid pipeline configuration"


def _initial_job(
    name: str, job: JobDefinition, eligibility: JobEligibility, created_at: int
) -> InitialJob:
    if name in eligibility.ready:
        status = JobStatus.QUEUED
    elif name in eligibility.pending:
        status = JobStatus.PENDING
    elif name in eligibility.skipped:
        status = JobStatus.SKIPPED
    else:
        raise ValueError("Missing eligibility for a validated job")
    artifacts = job.artifacts
    return InitialJob(
        name=name,
        status=status,
        image=job.image,
        commands=tuple(job.commands),
        triggers=tuple(job.triggers),
        needs=tuple(job.needs),
        tags=tuple(job.tags),
        env=tuple(job.env),
        timeout_seconds=job.timeout,
        artifacts=InitialArtifacts(
            tuple(artifacts.paths),
            artifacts.expire_in,
            artifacts.expire_in_seconds,
        )
        if artifacts
        else None,
        queued_at=created_at if status is JobStatus.QUEUED else None,
        finished_at=created_at if status is JobStatus.SKIPPED else None,
    )


def initialize_pipeline(
    revision: TriggerRevision,
    source: str,
    *,
    created_at: int,
    default_timeout_seconds: int,
) -> InitialPipeline:
    """Prepare an immutable snapshot using Unix seconds for all timestamps.

    Invalid input produces a failed pipeline with an empty graph. A valid
    graph is retained even when every job is skipped. Persistence must
    recheck the original deadline before committing queued work.
    """
    timeout = validate_timeout(default_timeout_seconds)
    try:
        data = load_pipeline(source)
        timeout = _effective_timeout(data, timeout)
        pipeline = validate_document(data)
    except PipelineValidationError as error:
        validation_error = _diagnostic(error)
        graph = DependencyGraph(MappingProxyType({}), MappingProxyType({}), ())
        jobs: dict[str, InitialJob] = {}
        failed = True
    else:
        validation_error = None
        graph = pipeline.graph
        eligibility = evaluate_eligibility(pipeline, revision.trigger_kind)
        jobs = {
            name: _initial_job(name, job, eligibility, created_at)
            for name, job in pipeline.config.jobs.items()
        }
        failed = eligibility.all_skipped

    return InitialPipeline(
        revision=revision,
        source=source,
        status=PipelineStatus.FAILED if failed else PipelineStatus.QUEUED,
        validation_error=validation_error,
        created_at=created_at,
        timeout_seconds=timeout,
        deadline=created_at + timeout,
        finished_at=created_at if failed else None,
        jobs=jobs,
        graph=graph,
    )
