"""Runner registry and assignment queries within caller-owned transactions."""

import sqlite3
from dataclasses import dataclass
from enum import Enum, auto

from pydantic import TypeAdapter, ValidationError

from orchestrator.pipeline import JobStatus, RunnerId

from .repository import CorruptExecutionError, JobId, PipelineId
from .snapshots import RunnerSummary

_TAGS = TypeAdapter(tuple[str, ...])


class RunnerNotFoundError(LookupError):
    """No registration exists for this runner ID."""


class RunnerNameConflictError(ValueError):
    """The supplied ID belongs to a different runner name."""


class RegistrationDecision(Enum):
    CREATED = auto()
    REFRESHED = auto()


@dataclass(frozen=True, slots=True)
class RunnerRegistration(RunnerSummary):
    tags: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ActiveJob:
    job_id: JobId
    pipeline_id: PipelineId
    name: str
    repository_name: str


@dataclass(frozen=True, slots=True)
class RunnerStatus(RunnerRegistration):
    last_seen_at: int
    current_jobs: tuple[ActiveJob, ...]


@dataclass(frozen=True, slots=True)
class RegistrationResult:
    decision: RegistrationDecision
    runner: RunnerStatus


def register(
    connection: sqlite3.Connection, registration: RunnerRegistration, now: int
) -> RegistrationDecision:
    runner_id = registration.runner_id
    existing = connection.execute(
        "SELECT name FROM RUNNER WHERE id = ?", (runner_id,)
    ).fetchone()
    if existing is not None and existing[0] != registration.name:
        raise RunnerNameConflictError(runner_id)

    tags = _TAGS.dump_json(registration.tags).decode()
    if existing is None:
        connection.execute(
            """INSERT INTO RUNNER (id, name, tags_json, last_seen_at)
               VALUES (?, ?, ?, ?)""",
            (runner_id, registration.name, tags, now),
        )
        return RegistrationDecision.CREATED
    connection.execute(
        "UPDATE RUNNER SET tags_json = ?, last_seen_at = ? WHERE id = ?",
        (tags, now, runner_id),
    )
    return RegistrationDecision.REFRESHED


def _decode_tags(raw: str) -> tuple[str, ...]:
    try:
        return _TAGS.validate_json(raw, strict=True)
    except ValidationError as error:
        raise CorruptExecutionError("Invalid stored runner tags") from error


def registered_tags(
    connection: sqlite3.Connection, runner_id: RunnerId
) -> tuple[str, ...]:
    """Read capabilities without loading assignments or changing last_seen_at."""
    row = connection.execute(
        "SELECT tags_json FROM RUNNER WHERE id = ?", (runner_id,)
    ).fetchone()
    if row is None:
        raise RunnerNotFoundError(runner_id)
    return _decode_tags(row[0])


def record_poll(
    connection: sqlite3.Connection, runner_id: RunnerId, now: int
) -> None:
    """Record a poll after registration lookup in the same write transaction."""
    connection.execute(
        "UPDATE RUNNER SET last_seen_at = ? WHERE id = ?", (now, runner_id)
    )


def assigned_pipelines(
    connection: sqlite3.Connection, runner_id: RunnerId | None
) -> tuple[PipelineId, ...]:
    return tuple(
        PipelineId(row[0])
        for row in connection.execute(
            """SELECT DISTINCT pipeline_id FROM JOB
               WHERE status = ? AND (? IS NULL OR runner_id = ?)
               ORDER BY pipeline_id""",
            (JobStatus.RUNNING.value, runner_id, runner_id),
        )
    )


def statuses(
    connection: sqlite3.Connection, runner_id: RunnerId | None
) -> tuple[RunnerStatus, ...]:
    """Read live assignments after the caller has resolved deadlines."""
    jobs: dict[RunnerId, list[ActiveJob]] = {}
    for owner, job, pipeline, name, repository in connection.execute(
        """SELECT j.runner_id, j.id, j.pipeline_id, j.name, r.name
           FROM JOB j JOIN PIPELINE p ON p.id = j.pipeline_id
           JOIN REPOSITORY r ON r.id = p.repository_id
           WHERE j.status = ? AND (? IS NULL OR j.runner_id = ?)
           ORDER BY j.id""",
        (JobStatus.RUNNING.value, runner_id, runner_id),
    ):
        jobs.setdefault(RunnerId(owner), []).append(
            ActiveJob(JobId(job), PipelineId(pipeline), name, repository)
        )

    result: list[RunnerStatus] = []
    for identifier, name, raw_tags, seen in connection.execute(
        """SELECT id, name, tags_json, last_seen_at FROM RUNNER
           WHERE ? IS NULL OR id = ? ORDER BY id""",
        (runner_id, runner_id),
    ):
        tags = _decode_tags(raw_tags)
        key = RunnerId(identifier)
        result.append(
            RunnerStatus(key, name, tags, seen, tuple(jobs.get(key, ())))
        )
    if runner_id is not None and not result:
        raise RunnerNotFoundError(runner_id)
    return tuple(result)
