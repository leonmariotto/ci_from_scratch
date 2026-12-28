"""Explicit transactions on independent, short-lived SQLite connections."""

import sqlite3
from collections.abc import Generator
from contextlib import closing, contextmanager
from pathlib import Path

from .schema import SCHEMA


@contextmanager
def _open_connection(path: str | Path) -> Generator[sqlite3.Connection]:
    with closing(sqlite3.connect(path, autocommit=True)) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        if connection.execute("PRAGMA foreign_keys").fetchone() != (1,):
            raise sqlite3.DatabaseError("Foreign key enforcement unavailable")
        yield connection


@contextmanager
def _transaction(
    connection: sqlite3.Connection, *, write: bool
) -> Generator[None]:
    # Use SQL transaction control exclusively, including for transactional DDL.
    if not write:
        connection.execute("PRAGMA query_only = ON")
    connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
    try:
        yield
        connection.execute("COMMIT")
    finally:
        if connection.in_transaction:
            connection.execute("ROLLBACK")


@contextmanager
def read_transaction(path: str | Path) -> Generator[sqlite3.Connection]:
    """Read a consistent snapshot across queries."""
    with (
        _open_connection(path) as connection,
        _transaction(connection, write=False),
    ):
        yield connection


@contextmanager
def write_transaction(path: str | Path) -> Generator[sqlite3.Connection]:
    """Reserve the writer before loading mutable state."""
    with (
        _open_connection(path) as connection,
        _transaction(connection, write=True),
    ):
        yield connection


def _initialize_schema(connection: sqlite3.Connection) -> None:
    version = connection.execute("PRAGMA user_version").fetchone()[0]
    definitions = {
        sql
        for (sql,) in connection.execute(
            "SELECT sql FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'"
        )
    }
    if version == 0 and not definitions:
        for statement in SCHEMA:
            connection.execute(statement)
        connection.execute("PRAGMA user_version = 1")
    elif version != 1 or definitions != set(SCHEMA):
        raise sqlite3.DatabaseError("Incompatible orchestrator database schema")


def initialize_database(path: str | Path) -> None:
    """Initialize compatible storage and require WAL before accepting work."""
    with _open_connection(path) as connection:
        with _transaction(connection, write=True):
            _initialize_schema(connection)

        # Journal mode persists across connections. Change it outside the
        # transaction, only after confirming that this database belongs to us.
        mode = connection.execute("PRAGMA journal_mode = WAL").fetchone()
        if mode != ("wal",):
            raise sqlite3.DatabaseError("SQLite WAL mode unavailable")
