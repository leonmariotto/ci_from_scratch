"""Exercise individual persistence transitions independently of dispatch."""

from orchestrator import pipeline
from orchestrator.persistence import (
    ExecutionStore,
    JobId,
    StoredCommandResult,
    repository,
    write_transaction,
)
from orchestrator.pipeline import RunnerId


def claim_by_id(
    store: ExecutionStore, job_id: JobId, runner_id: RunnerId
) -> StoredCommandResult:
    """Apply a specific domain command for lifecycle and crash tests."""
    with write_transaction(store.path) as connection:
        before, name = repository.load_for_job(connection, job_id)
        result = pipeline.claim_job(
            before.execution, name, runner_id, now=store.clock()
        )
        saved = repository.save_changes(connection, before, result.state)
    return StoredCommandResult(saved, result.decision)
