"""Transactional batch upsert loader for SQLite and PostgreSQL.

Run the included example with: python loader.py
Use a PostgreSQL URL with: python loader.py --database-url postgresql://user:pass@localhost:5432/db
"""

from __future__ import annotations

import argparse
import os
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from typing import Any
from urllib.parse import urlparse


DEFAULT_SCHEMA = "public"
DEFAULT_TABLE = "products"
DEFAULT_COLUMNS = ("sku", "name", "price", "updated_at")


def _identifier(name: str) -> str:
    """Validate and quote a SQL identifier (table/schema/column name)."""
    if not name or not (name[0].isalpha() or name[0] == "_"):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    if not all(ch.isalnum() or ch == "_" for ch in name):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return '"' + name.replace('"', '""') + '"'


class DatabaseLoader:
    """Load mappings into a products-like table with all-or-nothing batches."""

    def __init__(self, database_url: str):
        self.database_url = database_url
        parsed = urlparse(database_url)
        self.dialect = "postgresql" if parsed.scheme.startswith("postgres") else "sqlite"
        if self.dialect == "sqlite":
            path = parsed.path if parsed.scheme == "sqlite" else database_url
            if path in ("", ":memory:", "/:memory:"):
                path = ":memory:"
            elif parsed.scheme == "sqlite" and path.startswith("/") and not path.startswith("//"):
                # sqlite:///relative.db is a relative path (urllib exposes its leading slash).
                path = path[1:]
            elif path.startswith("/") and len(path) > 2 and path[2] == ":":
                path = path[1:]  # sqlite:///C:/path on Windows
            self.connection = sqlite3.connect(path)
            self.connection.row_factory = sqlite3.Row
            self.connection.execute("PRAGMA foreign_keys = ON")
        else:
            try:
                import psycopg
            except ImportError as exc:
                raise RuntimeError(
                    "PostgreSQL support needs psycopg. Install it with: "
                    "python -m pip install 'psycopg[binary]'"
                ) from exc
            self.connection = psycopg.connect(database_url)

    def close(self) -> None:
        self.connection.close()

    def __enter__(self) -> "DatabaseLoader":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def create_schema(self, schema: str = DEFAULT_SCHEMA) -> None:
        if self.dialect == "sqlite":
            # SQLite has one default schema; no separate CREATE SCHEMA is needed.
            return
        with self.connection.cursor() as cursor:
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {_identifier(schema)}")
        self.connection.commit()

    def create_table(
        self,
        table: str = DEFAULT_TABLE,
        schema: str = DEFAULT_SCHEMA,
    ) -> None:
        table_sql = _identifier(table)
        target = table_sql if self.dialect == "sqlite" else f"{_identifier(schema)}.{table_sql}"
        if self.dialect == "sqlite":
            statement = f"""CREATE TABLE IF NOT EXISTS {target} (
                sku TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                price REAL NOT NULL CHECK (price >= 0),
                updated_at TEXT NOT NULL
            )"""
        else:
            statement = f"""CREATE TABLE IF NOT EXISTS {target} (
                sku TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                price DOUBLE PRECISION NOT NULL CHECK (price >= 0),
                updated_at TIMESTAMPTZ NOT NULL
            )"""
        with self.connection.cursor() if self.dialect == "postgresql" else _sqlite_cursor(self.connection) as cursor:
            cursor.execute(statement)
        self.connection.commit()

    def upsert_many(
        self,
        rows: Iterable[Mapping[str, Any]],
        *,
        table: str = DEFAULT_TABLE,
        schema: str = DEFAULT_SCHEMA,
        batch_size: int = 500,
    ) -> int:
        """Insert/update rows in one transaction; any error rolls back the batch."""
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        columns = DEFAULT_COLUMNS
        target = _identifier(table) if self.dialect == "sqlite" else f"{_identifier(schema)}.{_identifier(table)}"
        col_sql = ", ".join(_identifier(c) for c in columns)
        if self.dialect == "sqlite":
            placeholders = ", ".join("?" for _ in columns)
            values_sql = f"({placeholders})"
        else:
            placeholders = ", ".join("%s" for _ in columns)
            values_sql = f"({placeholders})"
        update_sql = ", ".join(
            f"{_identifier(c)} = EXCLUDED.{_identifier(c)}" for c in columns if c != "sku"
        )
        statement = (
            f"INSERT INTO {target} ({col_sql}) VALUES {values_sql} "
            f"ON CONFLICT ({_identifier('sku')}) DO UPDATE SET {update_sql}"
        )
        count = 0
        chunk: list[tuple[Any, ...]] = []
        try:
            for row in rows:
                missing = set(columns) - row.keys()
                if missing:
                    raise ValueError(f"Row is missing required fields: {', '.join(sorted(missing))}")
                chunk.append(tuple(row[column] for column in columns))
                if len(chunk) >= batch_size:
                    self._execute_batch(statement, chunk)
                    count += len(chunk)
                    chunk.clear()
            if chunk:
                self._execute_batch(statement, chunk)
                count += len(chunk)
            self.connection.commit()
            return count
        except Exception:
            self.connection.rollback()
            raise

    def _execute_batch(self, statement: str, rows: Sequence[tuple[Any, ...]]) -> None:
        with self.connection.cursor() if self.dialect == "postgresql" else _sqlite_cursor(self.connection) as cursor:
            cursor.executemany(statement, rows)

    def fetch_all(
        self, *, table: str = DEFAULT_TABLE, schema: str = DEFAULT_SCHEMA
    ) -> list[dict[str, Any]]:
        target = _identifier(table) if self.dialect == "sqlite" else f"{_identifier(schema)}.{_identifier(table)}"
        with self.connection.cursor() if self.dialect == "postgresql" else _sqlite_cursor(self.connection) as cursor:
            cursor.execute(f"SELECT sku, name, price, updated_at FROM {target} ORDER BY sku")
            rows = cursor.fetchall()
            if self.dialect == "postgresql":
                names = [column.name for column in cursor.description]
                return [dict(zip(names, row)) for row in rows]
            return [dict(row) for row in rows]


class _sqlite_cursor:
    """Context manager matching psycopg's cursor context behavior."""
    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection
    def __enter__(self):
        self.cursor = self.connection.cursor()
        return self.cursor
    def __exit__(self, *_: object):
        self.cursor.close()


def demo(database_url: str) -> None:
    first_load = [
        {"sku": "KB-100", "name": "Keyboard", "price": 49.99, "updated_at": "2026-12-01T09:00:00+00:00"},
        {"sku": "MS-200", "name": "Mouse", "price": 19.50, "updated_at": "2026-12-01T09:00:00+00:00"},
    ]
    changed_load = [
        {"sku": "KB-100", "name": "Keyboard Pro", "price": 69.99, "updated_at": "2026-12-01T10:00:00+00:00"},
        {"sku": "HD-300", "name": "Headphones", "price": 89.00, "updated_at": "2026-12-01T10:00:00+00:00"},
    ]
    with DatabaseLoader(database_url) as loader:
        loader.create_schema()
        loader.create_table()
        print(f"First load: {loader.upsert_many(first_load)} rows processed")
        print(f"Second load (one update, one insert): {loader.upsert_many(changed_load)} rows processed")
        print("Verified table contents:")
        for record in loader.fetch_all():
            print(record)


def main() -> None:
    parser = argparse.ArgumentParser(description="Transactional SQLite/PostgreSQL upsert demo")
    parser.add_argument(
        "--database-url",
        default=os.getenv("DATABASE_URL", "sqlite:///ingestion.db"),
        help="SQLite path/URL or PostgreSQL URL (or set DATABASE_URL)",
    )
    args = parser.parse_args()
    demo(args.database_url)


if __name__ == "__main__":
    main()
