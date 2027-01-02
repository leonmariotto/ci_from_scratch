"""Repository Design Pattern
Database access encapsulation.
Internal execution storage. The caller owns the transaction and expiry check.
"""

import sqlite3
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from graphlib import CycleError, TopologicalSorter
from types import MappingProxyType
from typing import Literal, NewType
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, ValidationError

from orchestrator.pipeline import (
    DependencyGraph,
    FailureReason,
    InitialArtifacts,
    JobAssignment,
    JobExecution,
    JobStatus,
    PipelineExecution,
    PipelineStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
)

PipelineId = NewType("PipelineId", int)
JobId = NewType("JobId", int)


class JobNotFoundError(LookupError):
    """No job has the requested ID."""


class PipelineNotFoundError(LookupError):
    """No pipeline has the requested ID."""


class CorruptExecutionError(sqlite3.DatabaseError):
    """The stored rows cannot describe a complete execution."""


@dataclass(frozen=True, slots=True)
class StoredExecution:
    pipeline_id: PipelineId
    job_ids: Mapping[str, JobId]
    execution: PipelineExecution

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "job_ids", MappingProxyType(dict(self.job_ids))
        )


class _JobConfig(BaseModel):
    """Resolved JSON fields. No YAML defaults or source validation apply here."""

    model_config = ConfigDict(
        strict=True, extra="forbid", hide_input_in_errors=True
    )
    image: str
    commands: tuple[str, ...]
    triggers: tuple[Literal["push"], ...]
    needs: tuple[str, ...]
    tags: tuple[str, ...]
    env: tuple[str, ...]
    artifacts: InitialArtifacts | None


def _job_lifecycle(job: JobExecution) -> tuple[str | int | None, ...]:
    """Bind the same lifecycle columns on insertion and subsequent updates."""
    assignment = job.assignment
    return (
        job.status.value,
        assignment.runner_id if assignment else None,
        job.queued_at,
        assignment.claimed_at if assignment else None,
        assignment.deadline if assignment else None,
        job.finished_at,
        job.result_received,
        job.failure_reason.value if job.failure_reason else None,
        job.exit_code,
        job.error,
    )


def _insert_job(
    connection: sqlite3.Connection, pipeline_id: PipelineId, job: JobExecution
) -> JobId:
    config = _JobConfig.model_validate(job, from_attributes=True)
    row = connection.execute(
        """INSERT INTO JOB (
            pipeline_id, name, config_json, timeout_seconds, status,
            runner_id, queued_at, claimed_at, deadline, finished_at,
            result_received, failure_reason, exit_code, error
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id""",
        (
            pipeline_id,
            job.name,
            config.model_dump_json(),
            job.timeout_seconds,
            *_job_lifecycle(job),
        ),
    ).fetchone()
    return JobId(row[0])


def insert(
    connection: sqlite3.Connection, execution: PipelineExecution
) -> StoredExecution:
    """Insert a new run, reusing only the repository with this exact URL."""
    if not connection.in_transaction:
        raise sqlite3.ProgrammingError("Insert requires a transaction")
    revision = execution.revision
    url = revision.repository_url
    name = urlsplit(url).path.rstrip("/").split("/")[-1].removesuffix(".git")
    connection.execute(
        """INSERT INTO REPOSITORY (name, clone_url) VALUES (?, ?)
           ON CONFLICT(clone_url) DO NOTHING""",
        (name, url),
    )
    repository_id = connection.execute(
        "SELECT id FROM REPOSITORY WHERE clone_url = ?", (url,)
    ).fetchone()[0]
    row = connection.execute(
        """INSERT INTO PIPELINE (
            repository_id, commit_sha, ref, trigger_kind, config_yaml,
            validation_error, status, created_at, timeout_seconds, deadline,
            cancel_requested_at, finished_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id""",
        (
            repository_id,
            revision.commit_sha,
            revision.ref,
            revision.trigger_kind.value,
            execution.source,
            execution.validation_error,
            execution.status.value,
            execution.created_at,
            execution.timeout_seconds,
            execution.deadline,
            execution.cancel_requested_at,
            execution.finished_at,
        ),
    ).fetchone()
    pipeline_id = PipelineId(row[0])
    # Resolve forward references only after every job has its generated ID.
    job_ids = {
        name: _insert_job(connection, pipeline_id, job)
        for name, job in execution.jobs.items()
    }
    connection.executemany(
        "INSERT INTO JOB_DEPENDENCY (job_id, prerequisite_job_id) VALUES (?, ?)",
        (
            (job_ids[name], job_ids[parent])
            for name, parents in execution.graph.predecessors.items()
            for parent in parents
        ),
    )
    return StoredExecution(pipeline_id, job_ids, execution)


def save_changes(
    connection: sqlite3.Connection,
    before: StoredExecution,
    after: PipelineExecution,
) -> StoredExecution:
    """Persist lifecycle changes from a domain transition in the caller's transaction."""
    if not connection.in_transaction:
        raise sqlite3.ProgrammingError("Save requires a transaction")
    previous = before.execution
    if after is previous:
        return before

    for name, job in after.jobs.items():
        if job == previous.jobs[name]:
            continue
        updated = connection.execute(
            """UPDATE JOB SET status = ?, runner_id = ?, queued_at = ?,
               claimed_at = ?, deadline = ?, finished_at = ?, result_received = ?,
               failure_reason = ?, exit_code = ?, error = ?
               WHERE id = ? AND pipeline_id = ?""",
            (*_job_lifecycle(job), before.job_ids[name], before.pipeline_id),
        )
        if updated.rowcount != 1:
            raise CorruptExecutionError("Job update did not affect one row")

    fields = (after.status.value, after.cancel_requested_at, after.finished_at)
    if fields != (
        previous.status.value,
        previous.cancel_requested_at,
        previous.finished_at,
    ):
        updated = connection.execute(
            """UPDATE PIPELINE SET status = ?, cancel_requested_at = ?,
               finished_at = ? WHERE id = ?""",
            (*fields, before.pipeline_id),
        )
        if updated.rowcount != 1:
            raise CorruptExecutionError(
                "Pipeline update did not affect one row"
            )
    return StoredExecution(before.pipeline_id, before.job_ids, after)


def _stored_enum[T: StrEnum](enum: type[T], value: str) -> T:
    try:
        return enum(value)
    except ValueError:
        raise CorruptExecutionError(f"Invalid stored {enum.__name__}") from None


def _decode_job_config(raw: str) -> _JobConfig:
    try:
        return _JobConfig.model_validate_json(raw)
    except ValidationError:
        raise CorruptExecutionError(
            "Invalid stored job configuration"
        ) from None


@dataclass(frozen=True, slots=True)
class QueuedJob:
    job_id: JobId
    pipeline_id: PipelineId
    tags: tuple[str, ...]


def queued_jobs(connection: sqlite3.Connection) -> Iterator[QueuedJob]:
    """Stream the global FIFO queue after the caller applies due transitions."""
    for job_id, pipeline_id, queued_at, raw in connection.execute(
        """SELECT j.id, j.pipeline_id, j.queued_at, j.config_json
           FROM JOB j JOIN PIPELINE p ON p.id = j.pipeline_id
           WHERE j.status = ? AND j.runner_id IS NULL
             AND p.status IN (?, ?)
           ORDER BY j.queued_at ASC, j.id ASC""",
        (
            JobStatus.QUEUED.value,
            PipelineStatus.QUEUED.value,
            PipelineStatus.RUNNING.value,
        ),
    ):
        if queued_at is None:
            raise CorruptExecutionError("Queued job has no queue timestamp")
        yield QueuedJob(
            JobId(job_id), PipelineId(pipeline_id), _decode_job_config(raw).tags
        )


def _load_job(row: sqlite3.Row) -> JobExecution:
    config = _decode_job_config(row["config_json"])
    runner, claimed, deadline = (
        row["runner_id"],
        row["claimed_at"],
        row["deadline"],
    )
    status = _stored_enum(JobStatus, row["status"])
    if runner is None and claimed is None and deadline is None:
        if row["result_received"] or status in (
            JobStatus.RUNNING,
            JobStatus.SUCCESS,
            JobStatus.FAILED,
            JobStatus.TIMED_OUT,
        ):
            raise CorruptExecutionError("Missing job assignment")
        assignment = None
    elif runner is None or claimed is None or deadline is None:
        raise CorruptExecutionError("Partial job assignment")
    elif status in (JobStatus.PENDING, JobStatus.QUEUED, JobStatus.SKIPPED):
        raise CorruptExecutionError("Unexpected job assignment")
    else:
        assignment = JobAssignment(
            runner_id=RunnerId(runner), claimed_at=claimed, deadline=deadline
        )
    reason = row["failure_reason"]
    return JobExecution(
        name=row["name"],
        image=config.image,
        commands=config.commands,
        triggers=config.triggers,
        needs=config.needs,
        tags=config.tags,
        env=config.env,
        artifacts=config.artifacts,
        timeout_seconds=row["timeout_seconds"],
        status=status,
        queued_at=row["queued_at"],
        finished_at=row["finished_at"],
        assignment=assignment,
        result_received=bool(row["result_received"]),
        failure_reason=_stored_enum(FailureReason, reason)
        if reason is not None
        else None,
        exit_code=row["exit_code"],
        error=row["error"],
    )


def _load_graph(
    connection: sqlite3.Connection,
    pipeline_id: PipelineId,
    jobs: Mapping[str, JobExecution],
    job_ids: Mapping[str, JobId],
) -> DependencyGraph:
    names = {job_id: name for name, job_id in job_ids.items()}
    edges: dict[str, set[str]] = {name: set() for name in jobs}
    for child, parent in connection.execute(
        """SELECT d.job_id, d.prerequisite_job_id FROM JOB_DEPENDENCY d
           JOIN JOB j ON j.id = d.job_id WHERE j.pipeline_id = ?""",
        (pipeline_id,),
    ):
        if parent not in names:
            raise CorruptExecutionError("Prerequisite outside pipeline")
        edges[names[child]].add(names[parent])

    # Edge rows have no order. The resolved needs list preserves declaration order.
    predecessors = {name: job.needs for name, job in jobs.items()}
    children: dict[str, list[str]] = {name: [] for name in jobs}
    for name, needs in predecessors.items():
        if len(needs) != len(edges[name]) or set(needs) != edges[name]:
            raise CorruptExecutionError(
                "Stored dependencies disagree with needs"
            )
        for parent in needs:
            children[parent].append(name)
    try:
        order = tuple(TopologicalSorter(predecessors).static_order())
    except CycleError as error:
        raise CorruptExecutionError("Cyclic stored dependencies") from error
    return DependencyGraph(
        MappingProxyType(predecessors),
        MappingProxyType(
            {name: tuple(group) for name, group in children.items()}
        ),
        order,
    )


def load(
    connection: sqlite3.Connection, pipeline_id: PipelineId
) -> StoredExecution:
    """Read one snapshot without consulting the source or advancing time."""
    if not connection.in_transaction:
        raise sqlite3.ProgrammingError("Load requires a transaction")
    cursor = connection.cursor()
    cursor.row_factory = sqlite3.Row
    pipeline = cursor.execute(
        """SELECT p.*, r.clone_url FROM PIPELINE p
           LEFT JOIN REPOSITORY r ON r.id = p.repository_id WHERE p.id = ?""",
        (pipeline_id,),
    ).fetchone()
    if pipeline is None:
        raise PipelineNotFoundError(pipeline_id)
    if pipeline["clone_url"] is None:
        raise CorruptExecutionError("Missing repository")

    jobs: dict[str, JobExecution] = {}
    job_ids: dict[str, JobId] = {}
    for row in cursor.execute(
        "SELECT * FROM JOB WHERE pipeline_id = ? ORDER BY id", (pipeline_id,)
    ):
        job = _load_job(row)
        jobs[job.name] = job
        job_ids[job.name] = JobId(row["id"])
    if (pipeline["validation_error"] is None) != bool(jobs):
        raise CorruptExecutionError(
            "Stored jobs disagree with validation outcome"
        )

    execution = PipelineExecution(
        revision=TriggerRevision(
            repository_url=pipeline["clone_url"],
            commit_sha=pipeline["commit_sha"],
            ref=pipeline["ref"],
            trigger_kind=_stored_enum(TriggerKind, pipeline["trigger_kind"]),
        ),
        source=pipeline["config_yaml"],
        validation_error=pipeline["validation_error"],
        status=_stored_enum(PipelineStatus, pipeline["status"]),
        created_at=pipeline["created_at"],
        timeout_seconds=pipeline["timeout_seconds"],
        deadline=pipeline["deadline"],
        cancel_requested_at=pipeline["cancel_requested_at"],
        finished_at=pipeline["finished_at"],
        jobs=jobs,
        graph=_load_graph(connection, pipeline_id, jobs, job_ids),
    )
    return StoredExecution(pipeline_id, job_ids, execution)


def load_for_job(
    connection: sqlite3.Connection, job_id: JobId
) -> tuple[StoredExecution, str]:
    """Resolve the job and load its entire pipeline in the same snapshot."""
    if not connection.in_transaction:
        raise sqlite3.ProgrammingError("Job lookup requires a transaction")
    row = connection.execute(
        "SELECT pipeline_id, name FROM JOB WHERE id = ?", (job_id,)
    ).fetchone()
    if row is None:
        raise JobNotFoundError(job_id)
    return load(connection, PipelineId(row[0])), row[1]


def pipeline_ids(connection: sqlite3.Connection) -> tuple[PipelineId, ...]:
    """Collect IDs before lifecycle updates can change the rows being read."""
    return tuple(
        PipelineId(row[0])
        for row in connection.execute("SELECT id FROM PIPELINE ORDER BY id")
    )


def due_pipeline_ids(
    connection: sqlite3.Connection, now: int
) -> tuple[PipelineId, ...]:
    """Collect each affected execution once before changing any job states."""
    return tuple(
        PipelineId(row[0])
        for row in connection.execute(
            """SELECT id FROM PIPELINE
               WHERE status IN (?, ?) AND (
                   deadline <= ? OR id IN (
                       SELECT pipeline_id FROM JOB WHERE status = ? AND deadline <= ?
                   )
               ) ORDER BY id""",
            (
                PipelineStatus.QUEUED.value,
                PipelineStatus.RUNNING.value,
                now,
                JobStatus.RUNNING.value,
                now,
            ),
        )
    )


def active_pipeline_ids(
    connection: sqlite3.Connection,
) -> tuple[PipelineId, ...]:
    """Discover work from persisted status independently of notifications."""
    return tuple(
        PipelineId(row[0])
        for row in connection.execute(
            "SELECT id FROM PIPELINE WHERE status IN (?, ?) ORDER BY id",
            (PipelineStatus.QUEUED.value, PipelineStatus.RUNNING.value),
        )
    )


def runner_names(
    connection: sqlite3.Connection, pipeline_id: PipelineId
) -> dict[RunnerId, str]:
    """Look up assigned runner names together for one pipeline."""
    return {
        RunnerId(runner_id): name
        for runner_id, name in connection.execute(
            """SELECT DISTINCT r.id, r.name FROM JOB j
               JOIN RUNNER r ON r.id = j.runner_id WHERE j.pipeline_id = ?""",
            (pipeline_id,),
        )
    }
