"""Explicit transactions on independent, short-lived SQLite connections."""

import sqlite3
from collections.abc import Generator
from contextlib import AbstractContextManager, closing, contextmanager
from pathlib import Path

from .schema import SCHEMA


@contextmanager
def _transaction(
    path: str | Path, *, write: bool
) -> Generator[sqlite3.Connection]:
    # Use SQL transaction control exclusively, including for transactional DDL.
    with closing(sqlite3.connect(path, autocommit=True)) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        if connection.execute("PRAGMA foreign_keys").fetchone() != (1,):
            raise sqlite3.DatabaseError("Foreign key enforcement unavailable")

        if not write:
            connection.execute("PRAGMA query_only = ON")
        connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        try:
            yield connection
            connection.execute("COMMIT")
        finally:
            if connection.in_transaction:
                connection.execute("ROLLBACK")


def read_transaction(
    path: str | Path,
) -> AbstractContextManager[sqlite3.Connection]:
    """Read a consistent snapshot across queries."""
    return _transaction(path, write=False)


def write_transaction(
    path: str | Path,
) -> AbstractContextManager[sqlite3.Connection]:
    """Reserve the writer before loading mutable state."""
    return _transaction(path, write=True)


def initialize_database(path: str | Path) -> None:
    """Create an empty database or verify the existing schema without repair."""
    with write_transaction(path) as connection:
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
            raise sqlite3.DatabaseError(
                "Incompatible orchestrator database schema"
            )
