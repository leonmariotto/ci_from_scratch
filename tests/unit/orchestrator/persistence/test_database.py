"""Storage contracts exercised through separate connections to real files."""

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from orchestrator.persistence import (
    database,
    initialize_database,
    read_transaction,
    write_transaction,
)


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "orchestrator.db"
    initialize_database(path)
    return path


REPOSITORY = "INSERT INTO REPOSITORY(name, clone_url) VALUES ('project', ?)"
PIPELINE = """
    INSERT INTO PIPELINE(repository_id, commit_sha, ref, trigger_kind,
                         config_yaml, status, created_at, timeout_seconds, deadline)
    VALUES (?, 'abc', 'refs/heads/main', 'push', 'jobs: {}', 'Queued',
            1700000000, 4294967295, 5994967295)
"""
JOB = """
    INSERT INTO JOB(pipeline_id, name, status, config_json, timeout_seconds)
    VALUES (?, ?, 'Pending', '{}', 1)
"""
EDGE = "INSERT INTO JOB_DEPENDENCY VALUES (?, ?)"


@pytest.fixture
def graph(db: Path) -> Path:
    with write_transaction(db) as connection:
        connection.execute(REPOSITORY, ("git/project.git",))
        connection.executemany(PIPELINE, [(1,), (1,)])
        connection.executemany(JOB, [(1, "build"), (1, "Build"), (2, "build")])
        connection.execute(EDGE, (2, 1))
        connection.execute("INSERT INTO RUNNER VALUES (42, 'linux', '[]', 100)")
    return db


def test_reopen_preserves_data_and_enforces_foreign_keys(graph):
    initialize_database(graph)
    with read_transaction(graph) as connection:
        assert connection.execute("PRAGMA foreign_keys").fetchone() == (1,)
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        assert connection.execute(
            "SELECT * FROM JOB_DEPENDENCY"
        ).fetchall() == [(2, 1)]
        assert connection.execute(
            "SELECT name, result_received FROM JOB ORDER BY id"
        ).fetchall() == [("build", 0), ("Build", 0), ("build", 0)]
        assert connection.execute(
            "SELECT timeout_seconds, deadline FROM PIPELINE WHERE id = 1"
        ).fetchone() == (4294967295, 5994967295)
    with write_transaction(graph) as connection:
        connection.execute(
            "UPDATE JOB SET runner_id = 42, timeout_seconds = 4294967295"
        )
        connection.execute(REPOSITORY, ("git/Project.git",))


@pytest.mark.parametrize(
    ("statement", "params"),
    [
        (REPOSITORY, ("git/project.git",)),
        (REPOSITORY, (None,)),
        (PIPELINE, (99,)),
        (JOB, (99, "test")),
        (JOB, (1, "build")),
        (EDGE, (2, 1)),
        (EDGE, (99, 1)),
        (EDGE, (1, 99)),
        (EDGE, (3, 1)),
        ("UPDATE JOB_DEPENDENCY SET prerequisite_job_id = 3", ()),
        ("UPDATE JOB SET pipeline_id = 2 WHERE id = 2", ()),
        (
            "REPLACE INTO JOB(id, pipeline_id, name, status, config_json, timeout_seconds) VALUES (2, 2, 'test', 'Pending', '{}', 1)",
            (),
        ),
        ("UPDATE OR REPLACE JOB SET id = 2 WHERE id = 3", ()),
        ("UPDATE JOB SET runner_id = 99", ()),
        (
            "INSERT INTO RUNNER(name, tags_json, last_seen_at) VALUES ('a','[]',1)",
            (),
        ),
        ("UPDATE PIPELINE SET status = 'QUEUED'", ()),
        ("UPDATE JOB SET status = 'PENDING'", ()),
        ("UPDATE JOB SET result_received = 2", ()),
        ("UPDATE PIPELINE SET deadline = 1.5", ()),
    ],
)
def test_integrity(graph, statement, params):
    with (
        write_transaction(graph) as connection,
        pytest.raises(sqlite3.IntegrityError),
    ):
        connection.execute(statement, params)


@pytest.mark.parametrize("seconds", [0, 4294967296])
@pytest.mark.parametrize("table", ["PIPELINE", "JOB"])
def test_duration_bounds(graph, table, seconds):
    with (
        write_transaction(graph) as connection,
        pytest.raises(sqlite3.IntegrityError),
    ):
        connection.execute(
            f"UPDATE {table} SET timeout_seconds = ?", (seconds,)
        )


def test_writer_reserves_lock_before_first_query(db):
    with write_transaction(db) as first, read_transaction(db) as second:
        assert first.in_transaction and second.in_transaction
        second.execute("PRAGMA query_only = OFF")
        second.execute("PRAGMA busy_timeout = 0")
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            second.execute(REPOSITORY, ("other",))


def test_read_only_snapshot(db):
    with read_transaction(db) as connection:
        assert connection.in_transaction
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            connection.execute(REPOSITORY, ("project",))


@pytest.mark.parametrize("commit_failure", [False, True])
def test_rollback_and_close(db, commit_failure):
    trace = []
    connection = None
    with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
        with write_transaction(db) as connection:
            connection.set_trace_callback(trace.append)
            connection.execute(REPOSITORY, ("project",))
            if commit_failure:
                connection.execute("PRAGMA defer_foreign_keys = ON")
            connection.execute(PIPELINE, (99,))
    assert ("COMMIT" in trace) == commit_failure
    assert trace[-1] == "ROLLBACK"
    assert connection is not None
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connection.execute("SELECT 1")
    with read_transaction(db) as reader:
        assert reader.execute("SELECT * FROM REPOSITORY").fetchall() == []


def test_schema_creation_is_atomic(tmp_path, monkeypatch):
    path = tmp_path / "empty.db"
    with monkeypatch.context() as patch:
        patch.setattr(database, "SCHEMA", (*database.SCHEMA, "INVALID SQL"))
        with pytest.raises(sqlite3.OperationalError):
            initialize_database(path)
    with read_transaction(path) as reader:
        assert reader.execute("SELECT * FROM sqlite_schema").fetchall() == []
    initialize_database(path)


@pytest.mark.parametrize(
    "change",
    ["PRAGMA user_version = 2", "DROP TRIGGER dependency_same_pipeline"],
)
def test_incompatible_database_is_preserved(graph, change):
    with write_transaction(graph) as connection:
        connection.execute(change)
    original = graph.read_bytes()
    with pytest.raises(sqlite3.DatabaseError, match="Incompatible"):
        initialize_database(graph)
    assert graph.read_bytes() == original


def test_unavailable_foreign_keys_abort_before_initialization(
    tmp_path, monkeypatch
):
    path = tmp_path / "unsupported.db"
    connect = sqlite3.connect

    def ignore_foreign_keys(path, *, autocommit):
        connection = connect(path, autocommit=autocommit)
        connection.set_authorizer(
            lambda action, name, *_: (
                sqlite3.SQLITE_IGNORE
                if action == sqlite3.SQLITE_PRAGMA and name == "foreign_keys"
                else sqlite3.SQLITE_OK
            )
        )
        return connection

    monkeypatch.setattr(sqlite3, "connect", ignore_foreign_keys)
    with pytest.raises(sqlite3.DatabaseError, match="Foreign key enforcement"):
        initialize_database(path)
    assert path.stat().st_size == 0


def test_commit_with_an_existing_reader_preserves_both_snapshots(db):
    query = "SELECT clone_url FROM REPOSITORY"
    with read_transaction(db) as reader:
        # The first SELECT establishes the snapshot. BEGIN alone is deferred.
        assert reader.execute(query).fetchall() == []
        with write_transaction(db) as writer:
            writer.execute("PRAGMA busy_timeout = 0")
            writer.execute(REPOSITORY, ("git/project.git",))
        assert reader.execute(query).fetchall() == []
        with read_transaction(db) as fresh:
            assert fresh.execute(query).fetchall() == [("git/project.git",)]


def test_initialization_enables_persistent_wal_and_upgrades_existing_files(
    graph,
):
    with read_transaction(graph) as reader:
        assert reader.execute("PRAGMA journal_mode").fetchone() == ("wal",)

    # Simulate a database created before WAL was enabled.
    with closing(sqlite3.connect(graph, autocommit=True)) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        assert connection.execute("PRAGMA foreign_keys").fetchone() == (1,)
        assert connection.execute(
            "PRAGMA journal_mode = DELETE"
        ).fetchone() == ("delete",)
    initialize_database(graph)
    with write_transaction(graph) as writer:
        assert writer.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert writer.execute("SELECT * FROM JOB_DEPENDENCY").fetchall() == [
            (2, 1)
        ]


def test_startup_rejects_unavailable_wal():
    # SQLite accepts the pragma for in-memory databases but returns 'memory'.
    with pytest.raises(sqlite3.DatabaseError, match="WAL"):
        initialize_database(":memory:")


def test_incompatible_rollback_database_keeps_its_journal_mode(tmp_path):
    path = tmp_path / "other.db"
    with write_transaction(path) as connection:
        connection.execute("CREATE TABLE unrelated (id INTEGER PRIMARY KEY)")
    original = path.read_bytes()
    with pytest.raises(sqlite3.DatabaseError, match="Incompatible"):
        initialize_database(path)
    assert path.read_bytes() == original
