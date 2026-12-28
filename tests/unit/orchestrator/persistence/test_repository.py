"""Round-trip resolved executions without rerunning pipeline initialization."""

import sqlite3
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType

import pytest

from orchestrator.persistence import (
    initialize_database,
    read_transaction,
    write_transaction,
)
from orchestrator.persistence.repository import (
    CorruptExecutionError,
    PipelineId,
    PipelineNotFoundError,
    insert,
    load,
)
from orchestrator.pipeline import (
    FailureReason,
    JobResult,
    JobStatus,
    PipelineExecution,
    RunnerId,
    TriggerKind,
    TriggerRevision,
    cancel_pipeline,
    claim_job,
    initialize_pipeline,
    report_result,
    start_execution,
)

REVISION = TriggerRevision(
    "http://git.ci.internal/git/project.git",
    "a" * 40,
    "refs/heads/main",
    TriggerKind.PUSH,
)
MIXED = """
jobs:
  end: {image: alpine, commands: [], triggers: [push], needs: [build, Build]}
  Build: {image: alpine, commands: [], triggers: [push], needs: [root]}
  build: {image: alpine, commands: [], triggers: [push], needs: [root]}
  isolated: {image: alpine, commands: [], triggers: [], artifacts: {paths: [out]}}
  root:
    image: alpine:latest
    commands: ['echo café', make]
    triggers: [push]
    tags: [linux, docker]
    env: [DEBUG=1, HOME]
    artifacts: {paths: [bin, lib], expire_in: 02w}
"""
MAXIMUM = """
timeout: 4294967295
jobs:
  root:
    image: alpine
    commands: []
    triggers: [push]
    timeout: 4294967295
    artifacts: {paths: [bin], expire_in: "4294967295"}
"""


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "orchestrator.db"
    initialize_database(path)
    return path


def execution(
    source: str = MIXED, *, created_at: int = 1700000000
) -> PipelineExecution:
    return start_execution(
        initialize_pipeline(
            REVISION,
            source,
            created_at=created_at,
            default_timeout_seconds=10800,
        )
    )


@pytest.mark.parametrize(
    "source",
    [
        "jobs: [",
        "jobs: {}",
        "jobs: {a: {image: alpine, commands: [], triggers: [push], needs: [a]}}",
        MIXED.replace("[push]", "[]"),
        MIXED,
    ],
)
def test_reload_from_storage_alone(db, source, monkeypatch):
    state = execution(source)
    with write_transaction(db) as connection:
        stored = insert(connection, state)
        assert stored.execution == state
        assert isinstance(stored.job_ids, MappingProxyType)
        assert tuple(stored.job_ids) == tuple(state.jobs)
        assert load(connection, stored.pipeline_id) == stored

    def unexpected(*args, **kwargs):
        pytest.fail("reload must not parse, validate or filter source")

    for target in (
        "initialization.load_pipeline",
        "initialization.validate_document",
        "initialization.evaluate_eligibility",
        "initialization._effective_timeout",
        "parser.build_dependency_graph",
        "parser.parse_pipeline",
        "schema.PipelineConfig.model_validate",
    ):
        monkeypatch.setattr("orchestrator.pipeline." + target, unexpected)

    initialize_database(db)
    with read_transaction(db) as connection:
        loaded = load(connection, stored.pipeline_id)
    assert loaded == stored
    assert tuple(loaded.execution.jobs) == tuple(state.jobs)
    if source == MIXED:
        assert loaded.execution.graph.predecessors["end"] == ("build", "Build")
        assert loaded.execution.graph.dependents["root"] == ("Build", "build")
        assert loaded.execution.jobs["isolated"].status is JobStatus.SKIPPED
        assert loaded.execution.jobs["root"].timeout_seconds == 600
        assert loaded.execution.timeout_seconds == 10800
        artifacts = loaded.execution.jobs["isolated"].artifacts
        assert artifacts is not None
        assert artifacts.expire_in_seconds == 604800


def test_maximum_intervals_preserve_absolute_deadline(db):
    state = execution(MAXIMUM)
    with write_transaction(db) as connection:
        stored = insert(connection, state)
    with read_transaction(db) as connection:
        assert connection.execute(
            "SELECT deadline FROM PIPELINE"
        ).fetchone() == (5994967295,)
        loaded = load(connection, stored.pipeline_id)
    assert loaded == stored
    assert loaded.execution.deadline == 5994967295
    job = loaded.execution.jobs["root"]
    assert job.timeout_seconds == 4294967295
    assert job.artifacts is not None
    assert job.artifacts.expire_in == "4294967295"
    assert job.artifacts.expire_in_seconds == 4294967295


def test_only_url_is_reused(db):
    state = execution()
    changed = replace(state, revision=replace(REVISION, commit_sha="b" * 40))
    other_url = "http://other/git/project.git"
    other = replace(state, revision=replace(REVISION, repository_url=other_url))
    with write_transaction(db) as connection:
        runs = [
            insert(connection, run) for run in (state, state, changed, other)
        ]
    with read_transaction(db) as connection:
        assert connection.execute(
            "SELECT name, clone_url FROM REPOSITORY ORDER BY id"
        ).fetchall() == [
            ("project", REVISION.repository_url),
            ("project", other_url),
        ]
        assert len({run.pipeline_id for run in runs}) == 4
        assert len(
            {job for run in runs for job in run.job_ids.values()}
        ) == 4 * len(state.jobs)
        for run in runs:
            assert load(connection, run.pipeline_id) == run


@pytest.mark.parametrize(
    "result",
    [
        JobResult(outcome=JobStatus.SUCCESS, exit_code=0),
        JobResult(
            outcome=JobStatus.FAILED,
            failure_reason=FailureReason.EXECUTOR_FAILED,
            exit_code=2,
            error="command failed",
        ),
    ],
)
def test_assignment_result_and_cancellation(db, result):
    runner = RunnerId(0)
    running = claim_job(execution(created_at=0), "root", runner, now=0).state
    finished = report_result(
        running, "root", runner, result, outputs_available=True, now=0
    ).state
    cancelled = cancel_pipeline(running, now=0).state
    with write_transaction(db) as connection:
        connection.execute("INSERT INTO RUNNER VALUES (0, 'test', '[]', 0)")
        runs = [
            insert(connection, state)
            for state in (running, finished, cancelled)
        ]
    with read_transaction(db) as connection:
        for run in runs:
            assert load(connection, run.pipeline_id) == run


def test_caller_controls_rollback(db):
    state = execution()
    with pytest.raises(RuntimeError, match="abort"):
        with write_transaction(db) as connection:
            stored = insert(connection, state)
            assert load(connection, stored.pipeline_id) == stored
            with (
                read_transaction(db) as reader,
                pytest.raises(PipelineNotFoundError),
            ):
                load(reader, stored.pipeline_id)
            raise RuntimeError("abort")
    with read_transaction(db) as reader:
        assert reader.execute("SELECT * FROM REPOSITORY").fetchall() == []
        with pytest.raises(PipelineNotFoundError):
            load(reader, PipelineId(1))


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE JOB SET config_json = '{'",
        "UPDATE JOB SET config_json = '{}'",
        "UPDATE JOB SET config_json = json_set(config_json, '$.commands', 0)",
        "UPDATE JOB SET claimed_at = 0",
        "UPDATE JOB SET status = 'Running'",
        "UPDATE JOB SET status = 'TimedOut'",
        "UPDATE JOB SET result_received = 1",
        "DELETE FROM JOB_DEPENDENCY",
        "INSERT INTO JOB_DEPENDENCY VALUES (4, 5)",
        "UPDATE PIPELINE SET validation_error = 'invalid'",
    ],
)
def test_corrupt_rows_are_distinct_from_missing_pipeline(db, statement):
    state = execution()
    with write_transaction(db) as connection:
        stored = insert(connection, state)
        connection.execute(statement)
    with read_transaction(db) as reader, pytest.raises(CorruptExecutionError):
        load(reader, stored.pipeline_id)


def test_matching_but_cyclic_edges_are_corrupt(db):
    state = execution()
    with write_transaction(db) as connection:
        stored = insert(connection, state)
        connection.execute("INSERT INTO JOB_DEPENDENCY VALUES (5, 1)")
        connection.execute(
            "UPDATE JOB SET config_json = json_set(config_json, '$.needs', json_array('end')) WHERE name = 'root'"
        )
        with pytest.raises(CorruptExecutionError, match="Cyclic"):
            load(connection, stored.pipeline_id)


def test_repository_requires_caller_transaction(db):
    state = execution()
    with write_transaction(db) as connection:
        connection.execute("ROLLBACK")
        with pytest.raises(sqlite3.ProgrammingError):
            insert(connection, state)
        with pytest.raises(sqlite3.ProgrammingError):
            load(connection, PipelineId(1))
        connection.execute("BEGIN IMMEDIATE")


@pytest.mark.parametrize(
    "damage",
    [
        "DELETE FROM REPOSITORY",
        "DELETE FROM JOB WHERE name = 'root'",
        "UPDATE PIPELINE SET status = 'Unknown'",
        "UPDATE JOB SET status = 'Unknown'",
    ],
)
def test_load_rejects_broken_references_and_enums(db, damage):
    state = execution()
    with pytest.raises(CorruptExecutionError):
        with write_transaction(db) as connection:
            stored = insert(connection, state)
            # Simulate damaged storage without committing any invalid rows.
            connection.execute("PRAGMA defer_foreign_keys = ON")
            connection.execute("PRAGMA ignore_check_constraints = ON")
            connection.execute(damage)
            load(connection, stored.pipeline_id)


def test_unclaimed_job_cannot_have_an_assignment(db):
    state = execution()
    with write_transaction(db) as connection:
        stored = insert(connection, state)
        connection.execute("INSERT INTO RUNNER VALUES (1, 'test', '[]', 0)")
        connection.execute(
            "UPDATE JOB SET runner_id = 1, claimed_at = 0, deadline = 100 WHERE name = 'root'"
        )
        with pytest.raises(
            CorruptExecutionError, match="Unexpected job assignment"
        ):
            load(connection, stored.pipeline_id)
