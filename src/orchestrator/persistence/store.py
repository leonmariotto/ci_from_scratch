"""Orchestrator operations that own their SQLite transactions.
Responsible for coordinating pipeline persistence operations. Connects the 
domain logic to SQLite while managing transaction boundaries and clock access.
"""

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from orchestrator.pipeline import (
    PipelineExecution,
    TriggerRevision,
    advance_time,
    initialize_pipeline,
    start_execution,
)

from . import repository
from .database import write_transaction
from .repository import StoredExecution


@dataclass(frozen=True, slots=True)
class ExecutionStore:
    """Use an initialized database and a clock returning integer Unix seconds."""

    path: str | Path
    clock: Callable[[], int]
    default_timeout_seconds: int = 10800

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
            current = advance_time(initial, now=self.clock())
            result = repository.save_changes(connection, stored, current)
        return result
