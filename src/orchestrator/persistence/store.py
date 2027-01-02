"""Orchestrator operations that own their SQLite transactions.
Responsible for coordinating pipeline persistence operations. Connects the
domain logic to SQLite while managing transaction boundaries and clock access.
"""

import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple, Self

from orchestrator import pipeline
from orchestrator.pipeline import (
    CommandDecision,
    CommandResult,
    JobResult,
    PipelineExecution,
    RunnerId,
    TriggerRevision,
    initialize_pipeline,
    start_execution,
)

from . import dispatch, repository, runners
from .database import initialize_database, read_transaction, write_transaction
from .repository import JobId, PipelineId, StoredExecution
from .snapshots import JobSnapshot, PipelineSnapshot, build_snapshot


class StoredCommandResult(NamedTuple):
    """Committed snapshot and the decision for the requested command."""

    stored: StoredExecution
    decision: CommandDecision


def _save_command(
    connection: sqlite3.Connection,
    before: StoredExecution,
    result: CommandResult,
) -> StoredCommandResult:
    # Even rejected commands can expire overdue jobs or the whole pipeline.
    stored = repository.save_changes(connection, before, result.state)
    return StoredCommandResult(stored, result.decision)


def _advance(
    connection: sqlite3.Connection, before: StoredExecution, now: int
) -> StoredExecution:
    """Advance time, propagate changes and commit it into persistent storage."""
    current = pipeline.advance_time(before.execution, now=now)
    return repository.save_changes(connection, before, current)


def _expire_due(
    connection: sqlite3.Connection,
    now: int,
    *,
    scope: tuple[PipelineId, ...] | None = None,
) -> None:
    due = repository.due_pipeline_ids(connection, now)
    if scope is not None:
        affected = frozenset(scope)
        due = tuple(pid for pid in due if pid in affected)
    for pipeline_id in due:
        _advance(connection, repository.load(connection, pipeline_id), now)


def _snapshot(
    connection: sqlite3.Connection, before: StoredExecution, now: int
) -> PipelineSnapshot:
    updated = _advance(connection, before, now)
    runners = repository.runner_names(connection, updated.pipeline_id)
    return build_snapshot(updated, runners)


@dataclass(frozen=True, slots=True)
class ExecutionStore:
    """Use an initialized database and a clock returning integer Unix seconds."""

    path: str | Path
    clock: Callable[[], int]
    default_timeout_seconds: int = 10800

    @classmethod
    def open(
        cls,
        path: str | Path,
        clock: Callable[[], int],
        default_timeout_seconds: int = 10800,
    ) -> Self:
        """Startup entry point. Return only after all recovery writes commit."""
        timeout = pipeline.validate_timeout(default_timeout_seconds)
        initialize_database(path)
        store = cls(path, clock, timeout)
        store.recover()
        return store

    def recover(self) -> None:
        """Reconcile committed work before accepting requests or runner polls."""
        with read_transaction(self.path) as connection:
            ids = repository.active_pipeline_ids(connection)

        # Release the discovery snapshot before taking each writer lock.
        # An interrupted startup can rediscover unfinished work on the next open.
        for pipeline_id in ids:
            with write_transaction(self.path) as connection:
                before = repository.load(connection, pipeline_id)
                current = pipeline.reconcile_execution(
                    before.execution, now=self.clock()
                )
                repository.save_changes(connection, before, current)

    def create_pipeline(
        self, revision: TriggerRevision, source: str
    ) -> StoredExecution:
        """Prepare the retrieved file before acquiring the writer lock."""
        initial = initialize_pipeline(
            revision,
            source,
            created_at=self.clock(),
            default_timeout_seconds=self.default_timeout_seconds,
        )
        return self.create(start_execution(initial))

    def create(self, initial: PipelineExecution) -> StoredExecution:
        """Commit a prepared execution with any expiry due during creation."""
        with write_transaction(self.path) as connection:
            stored = repository.insert(connection, initial)
            result = _advance(connection, stored, self.clock())
        return result

    def expire_due(self) -> None:
        """Commit a single deadline sweep at one post-lock cutoff."""
        with write_transaction(self.path) as connection:
            _expire_due(connection, self.clock())

    def _runner_statuses(
        self,
        connection: sqlite3.Connection,
        runner_id: RunnerId | None,
        now: int,
    ) -> tuple[runners.RunnerStatus, ...]:
        assigned = runners.assigned_pipelines(connection, runner_id)
        if assigned:
            _expire_due(connection, now, scope=assigned)
        return runners.statuses(connection, runner_id)

    def register_runner(
        self, registration: runners.RunnerRegistration
    ) -> runners.RegistrationResult:
        """Refresh capabilities without changing assignment ownership."""
        with write_transaction(self.path) as connection:
            now = self.clock()
            decision = runners.register(connection, registration, now)
            (status,) = self._runner_statuses(
                connection, registration.runner_id, now
            )
        return runners.RegistrationResult(decision, status)

    def get_runner(self, runner_id: RunnerId) -> runners.RunnerStatus:
        with write_transaction(self.path) as connection:
            (status,) = self._runner_statuses(
                connection, runner_id, self.clock()
            )
        return status

    def list_runners(self) -> tuple[runners.RunnerStatus, ...]:
        with write_transaction(self.path) as connection:
            statuses = self._runner_statuses(connection, None, self.clock())
        return statuses

    def claim_next(
        self, runner_id: RunnerId
    ) -> dispatch.JobSpecification | None:
        """Assign once per poll. Unknown runners raise RunnerNotFoundError."""
        with write_transaction(self.path) as connection:
            tags = runners.registered_tags(connection, runner_id)
            now = self.clock()
            runners.record_poll(connection, runner_id, now)
            _expire_due(connection, now)
            candidate = dispatch.first_compatible(
                repository.queued_jobs(connection), tags
            )
            if candidate is None:
                return None

            before, name = repository.load_for_job(connection, candidate.job_id)
            result = pipeline.claim_job(
                before.execution, name, runner_id, now=now
            )
            if result.decision is not CommandDecision.ACCEPTED:
                raise repository.CorruptExecutionError(
                    "Selected job cannot be claimed"
                )
            saved = _save_command(connection, before, result)
            specification = dispatch.build_specification(saved.stored, name)
        return specification

    def report_result(
        self,
        job_id: JobId,
        runner_id: RunnerId,
        result: JobResult,
        *,
        outputs_available: bool,
    ) -> StoredCommandResult:
        """Record a result and all dependent transitions together."""
        with write_transaction(self.path) as connection:
            before, name = repository.load_for_job(connection, job_id)
            command = pipeline.report_result(
                before.execution,
                name,
                runner_id,
                result,
                outputs_available=outputs_available,
                now=self.clock(),
            )
            saved = _save_command(connection, before, command)
        return saved

    def cancel_pipeline(self, pipeline_id: PipelineId) -> StoredCommandResult:
        """Commit cancellation and its final outcome in one transaction."""
        with write_transaction(self.path) as connection:
            before = repository.load(connection, pipeline_id)
            result = pipeline.cancel_pipeline(
                before.execution, now=self.clock()
            )
            saved = _save_command(connection, before, result)
        return saved

    def advance_time(self, pipeline_id: PipelineId) -> StoredExecution:
        """Apply all due transitions using one timestamp for the pipeline."""
        with write_transaction(self.path) as connection:
            before = repository.load(connection, pipeline_id)
            saved = _advance(connection, before, self.clock())
        return saved

    def get_pipeline(self, pipeline_id: PipelineId) -> PipelineSnapshot:
        """Resolve deadlines across the entire pipeline before reading status."""
        with write_transaction(self.path) as connection:
            before = repository.load(connection, pipeline_id)
            snapshot = _snapshot(connection, before, self.clock())
        return snapshot

    def list_pipeline_jobs(
        self, pipeline_id: PipelineId
    ) -> tuple[JobSnapshot, ...]:
        """Return the pipeline's jobs in declaration order."""
        return self.get_pipeline(pipeline_id).jobs

    def get_job(self, job_id: JobId) -> JobSnapshot:
        """A single-job read also applies expiry to siblings and dependents."""
        with write_transaction(self.path) as connection:
            before, name = repository.load_for_job(connection, job_id)
            snapshot = _snapshot(connection, before, self.clock())
            job = next(job for job in snapshot.jobs if job.name == name)
        return job

    def list_pipelines(self) -> tuple[PipelineSnapshot, ...]:
        """Apply one cutoff to every pipeline and commit the list atomically."""
        with write_transaction(self.path) as connection:
            ids = repository.pipeline_ids(connection)
            now = self.clock()
            snapshots = tuple(
                _snapshot(
                    connection, repository.load(connection, pipeline_id), now
                )
                for pipeline_id in ids
            )
        return snapshots
