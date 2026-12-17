from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
import re
import sqlite3
from typing import Any, AsyncIterator
import uuid

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from src.mdb_sync.config import settings


@dataclass
class _FakeRow:
    _data: dict[str, Any]
    _tuple: tuple[Any, ...]

    def __getattr__(self, item: str) -> Any:
        if item in self._data:
            return self._data[item]
        raise AttributeError(item)

    def __getitem__(self, idx: int) -> Any:
        return self._tuple[idx]


class FakeMDBCursor:
    """pyodbc-compatible cursor backed by SQLite + explicit Access metadata."""

    def __init__(self, conn: "FakeMDBConnection"):
        self._conn = conn
        self._sqlite_cur = conn.sqlite_conn.cursor()
        self._rows: list[Any] = []

    def tables(self, tableType: str = "TABLE") -> list[_FakeRow]:
        out: list[_FakeRow] = []
        for tbl_name in self._conn.schema_meta:
            out.append(
                _FakeRow(
                    {"table_name": tbl_name, "table_type": "TABLE"},
                    (None, None, tbl_name, "TABLE", None),
                )
            )
        return out

    def columns(self, table: str) -> list[_FakeRow]:
        meta = self._conn.schema_meta[table]
        out: list[_FakeRow] = []
        for idx, col in enumerate(meta["columns"], start=1):
            name, access_type, nullable = col
            row_tuple = (
                None,
                None,
                table,
                name,
                0,
                access_type,
                0,
                0,
                0,
                0,
                1 if nullable else 0,
                None,
                None,
                0,
                0,
                0,
                idx,
            )
            out.append(
                _FakeRow(
                    {
                        "table_name": table,
                        "column_name": name,
                        "data_type": 0,
                        "type_name": access_type,
                        "nullable": 1 if nullable else 0,
                        "ordinal_position": idx,
                    },
                    row_tuple,
                )
            )
        return out

    def primaryKeys(self, table: str) -> list[_FakeRow]:
        meta = self._conn.schema_meta[table]
        pk_cols = meta.get("pk", [])
        out: list[_FakeRow] = []
        for pos, col_name in enumerate(pk_cols, start=1):
            row_tuple = (None, None, table, col_name, pos, "PrimaryKey")
            out.append(
                _FakeRow(
                    {
                        "table_name": table,
                        "column_name": col_name,
                        "key_seq": pos,
                        "pk_name": "PrimaryKey",
                    },
                    row_tuple,
                )
            )
        return out

    def statistics(self, table: str, unique: bool = True, quick: bool = True) -> list[_FakeRow]:
        meta = self._conn.schema_meta[table]
        pk_cols = meta.get("pk", [])
        if not pk_cols:
            return []
        out: list[_FakeRow] = []
        for pos, col_name in enumerate(pk_cols, start=1):
            row_tuple = (None, None, table, 0, None, "PrimaryKey", 3, pos, col_name)
            out.append(
                _FakeRow(
                    {
                        "table_name": table,
                        "non_unique": 0,
                        "index_name": "PrimaryKey",
                        "ordinal_position": pos,
                        "column_name": col_name,
                    },
                    row_tuple,
                )
            )
        return out

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> "FakeMDBCursor":
        adapted_sql = sql.replace("[", '"').replace("]", '"')
        if self._conn.simulate_mdbtools:
            adapted_sql = re.sub(r"\s+ORDER\s+BY\s+.+$", "", adapted_sql, flags=re.IGNORECASE)

        self._sqlite_cur.execute(adapted_sql, params)
        raw_rows = self._sqlite_cur.fetchall()

        # Re-hydrate Python types matching Access ODBC output
        table_match = re.search(r'\bFROM\s+"([^"]+)"', adapted_sql, flags=re.IGNORECASE)
        tbl_name = table_match.group(1) if table_match else None
        col_names = [d[0] for d in (self._sqlite_cur.description or [])]
        col_type_lookup: dict[str, str] = {}
        if tbl_name and tbl_name in self._conn.schema_meta:
            col_type_lookup = {
                c[0]: c[1].upper() for c in self._conn.schema_meta[tbl_name]["columns"]
            }

        converted_rows: list[tuple[Any, ...]] = []
        for r in raw_rows:
            vals = []
            for col_name, val in zip(col_names, r):
                atype = col_type_lookup.get(col_name, "")
                if val is not None:
                    if atype in ("CURRENCY", "DECIMAL", "NUMERIC"):
                        val = Decimal(str(val))
                    elif atype == "DATETIME" and isinstance(val, str):
                        val = datetime.fromisoformat(val)
                    elif atype == "BIT" and isinstance(val, int):
                        # Access BIT frequently yields -1 / 0
                        val = -1 if val else 0
                vals.append(val)
            converted_rows.append(tuple(vals))

        if self._conn.simulate_mdbtools:
            converted_rows.reverse()

        self._rows = converted_rows
        self._offset = 0
        return self

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        if self._offset >= len(self._rows):
            return []
        chunk = self._rows[self._offset : self._offset + size]
        self._offset += len(chunk)
        return list(chunk)

    def fetchall(self) -> list[tuple[Any, ...]]:
        out = list(self._rows[self._offset :])
        self._offset = len(self._rows)
        return out

    def close(self) -> None:
        self._sqlite_cur.close()


class FakeMDBConnection:
    """In-memory SQLite-backed Access ODBC connection simulator for integration tests."""

    def __init__(self, simulate_mdbtools: bool = False):
        self.sqlite_conn = sqlite3.connect(":memory:")
        self.schema_meta: dict[str, dict[str, Any]] = {}
        self.simulate_mdbtools = simulate_mdbtools

    def cursor(self) -> FakeMDBCursor:
        return FakeMDBCursor(self)

    def register_table(
        self,
        name: str,
        columns: list[tuple[str, str, bool]],
        pk: list[str],
        sqlite_ddl: str,
    ) -> None:
        self.schema_meta[name] = {"columns": columns, "pk": pk}
        self.sqlite_conn.execute(sqlite_ddl)
        self.sqlite_conn.commit()

    def add_column(self, table: str, col_name: str, access_type: str, sqlite_type: str) -> None:
        self.schema_meta[table]["columns"].append((col_name, access_type, True))
        self.sqlite_conn.execute(f'ALTER TABLE "{table}" ADD COLUMN "{col_name}" {sqlite_type}')
        self.sqlite_conn.commit()

    def exec_write(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self.sqlite_conn.execute(sql, params)
        self.sqlite_conn.commit()

    def close(self) -> None:
        pass


@pytest_asyncio.fixture
async def pg_test_db() -> AsyncIterator[tuple[AsyncEngine, str]]:
    """Creates an isolated temporary async PostgreSQL database for each test and drops it afterwards."""
    base_url = settings.postgres_sqlalchemy_url
    admin_url = base_url.set(database="postgres")
    test_db_name = f"mdb_rep_test_{uuid.uuid4().hex[:12]}"
    test_db_url_obj = base_url.set(database=test_db_name)
    test_db_url = test_db_url_obj.render_as_string(hide_password=False)

    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT", pool_pre_ping=True)
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{test_db_name}"'))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL server not reachable for integration tests: {exc}")

    test_engine = create_async_engine(
        test_db_url_obj,
        pool_size=5,
        max_overflow=5,
        pool_pre_ping=True,
        connect_args={
            "timeout": 10,
            "command_timeout": 300.0,
            "server_settings": {
                "statement_timeout": "30000",
                "lock_timeout": "5000",
            },
        },
    )
    try:
        yield test_engine, test_db_url
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(
                    """
                    SELECT pg_terminate_backend(pid)
                    FROM pg_stat_activity
                    WHERE datname = :db AND pid <> pg_backend_pid()
                    """
                ),
                {"db": test_db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{test_db_name}"'))
        await admin_engine.dispose()
