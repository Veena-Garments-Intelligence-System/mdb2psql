from dataclasses import dataclass
import hashlib
import re
import subprocess
from typing import Any

import pyodbc
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from src.mdb_sync.logging_config import get_logger

logger = get_logger(__name__)

_ACCESS_TYPE_MAP: dict[str, str] = {
    "COUNTER": "BIGINT",
    "AUTOINCREMENT": "BIGINT",
    "LONG": "BIGINT",
    "LONG INTEGER": "BIGINT",
    "INT": "BIGINT",
    "INTEGER": "BIGINT",
    "INT4": "BIGINT",
    "BIGINT": "BIGINT",
    "INT8": "BIGINT",
    "SHORT": "INTEGER",
    "BYTE": "INTEGER",
    "SMALLINT": "INTEGER",
    "TINYINT": "INTEGER",
    "INT2": "INTEGER",
    "DOUBLE": "DOUBLE PRECISION",
    "SINGLE": "DOUBLE PRECISION",
    "FLOAT": "DOUBLE PRECISION",
    "REAL": "DOUBLE PRECISION",
    "CURRENCY": "NUMERIC(19,4)",
    "MONEY": "NUMERIC(19,4)",
    "DECIMAL": "NUMERIC(19,4)",
    "NUMERIC": "NUMERIC(19,4)",
    "DATETIME": "TIMESTAMP WITHOUT TIME ZONE",
    "DATE": "TIMESTAMP WITHOUT TIME ZONE",
    "TIME": "TIMESTAMP WITHOUT TIME ZONE",
    "TIMESTAMP": "TIMESTAMP WITHOUT TIME ZONE",
    "BIT": "BOOLEAN",
    "YESNO": "BOOLEAN",
    "BOOLEAN": "BOOLEAN",
    "BOOL": "BOOLEAN",
    "VARCHAR": "TEXT",
    "CHAR": "TEXT",
    "WVARCHAR": "TEXT",
    "WCHAR": "TEXT",
    "LONGCHAR": "TEXT",
    "LONGVARCHAR": "TEXT",
    "WLONGVARCHAR": "TEXT",
    "MEMO": "TEXT",
    "MEMO/HYPERLINK": "TEXT",
    "TEXT": "TEXT",
    "GUID": "TEXT",
    "REPLICATION ID": "TEXT",
    "UNIQUEIDENTIFIER": "TEXT",
    "BINARY": "BYTEA",
    "VARBINARY": "BYTEA",
    "LONGBINARY": "BYTEA",
    "LONGVARBINARY": "BYTEA",
    "OLEOBJECT": "BYTEA",
    "OLE": "BYTEA",
    "IMAGE": "BYTEA",
}

_SQL_CODE_MAP: dict[int, str] = {
    pyodbc.SQL_BIGINT: "BIGINT",
    pyodbc.SQL_INTEGER: "BIGINT",
    pyodbc.SQL_SMALLINT: "INTEGER",
    pyodbc.SQL_TINYINT: "INTEGER",
    pyodbc.SQL_DOUBLE: "DOUBLE PRECISION",
    pyodbc.SQL_FLOAT: "DOUBLE PRECISION",
    pyodbc.SQL_REAL: "DOUBLE PRECISION",
    pyodbc.SQL_DECIMAL: "NUMERIC(19,4)",
    pyodbc.SQL_NUMERIC: "NUMERIC(19,4)",
    pyodbc.SQL_TYPE_TIMESTAMP: "TIMESTAMP WITHOUT TIME ZONE",
    pyodbc.SQL_TYPE_DATE: "TIMESTAMP WITHOUT TIME ZONE",
    pyodbc.SQL_TYPE_TIME: "TIMESTAMP WITHOUT TIME ZONE",
    9: "TIMESTAMP WITHOUT TIME ZONE",  # Legacy ODBC SQL_DATETIME
    pyodbc.SQL_BIT: "BOOLEAN",
    pyodbc.SQL_BINARY: "BYTEA",
    pyodbc.SQL_VARBINARY: "BYTEA",
    pyodbc.SQL_LONGVARBINARY: "BYTEA",
    pyodbc.SQL_CHAR: "TEXT",
    pyodbc.SQL_VARCHAR: "TEXT",
    pyodbc.SQL_LONGVARCHAR: "TEXT",
    pyodbc.SQL_WCHAR: "TEXT",
    pyodbc.SQL_WVARCHAR: "TEXT",
    pyodbc.SQL_WLONGVARCHAR: "TEXT",
    pyodbc.SQL_GUID: "TEXT",
}


@dataclass(frozen=True)
class ColumnSchema:
    name: str
    access_type: str
    pg_type: str
    nullable: bool
    ordinal_position: int


@dataclass(frozen=True)
class TableSchema:
    name: str
    columns: list[ColumnSchema]
    pk_columns: list[str]


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def format_mdb_ident(name: str, is_mdbtools: bool) -> str:
    if is_mdbtools:
        return quote_ident(name)
    return "[" + name.replace("]", "]]") + "]"


def map_access_type_to_pg(type_name: str | None, sql_type_code: int | None = None) -> str:
    """Lossless mapping from Microsoft Access / ODBC SQL types to PostgreSQL types."""
    if type_name:
        normalized = type_name.strip().upper().split("(")[0].strip()
        if normalized in _ACCESS_TYPE_MAP:
            return _ACCESS_TYPE_MAP[normalized]
    if sql_type_code is not None and sql_type_code in _SQL_CODE_MAP:
        return _SQL_CODE_MAP[sql_type_code]
    return "TEXT"


def _row_attr(row: Any, attr: str, idx: int, default: Any = None) -> Any:
    if hasattr(row, attr):
        return getattr(row, attr)
    if isinstance(row, dict):
        return row.get(attr, default)
    try:
        return row[idx]
    except (IndexError, KeyError, TypeError):
        return default


def _is_user_table(table_name: str | None, table_type: str | None) -> bool:
    if not table_name:
        return False
    if table_type is not None and table_type.strip().upper() != "TABLE":
        return False
    return not table_name.startswith(("MSys", "~"))


def _list_user_tables(cursor: Any, mdb_path: str | None, is_mdbtools: bool) -> list[str]:
    try:
        # Never pass tableType="TABLE" to libmdbodbc — causes "Column TABLE_TYPE lost"
        raw_tables = cursor.tables()
        rows = raw_tables.fetchall() if hasattr(raw_tables, "fetchall") else list(raw_tables)
        type_counts: dict[str, int] = {}
        for row in rows:
            ttype = str(_row_attr(row, "table_type", 3) or "<NULL>")
            type_counts[ttype] = type_counts.get(ttype, 0) + 1
        tables = {
            str(_row_attr(row, "table_name", 2))
            for row in rows
            if _is_user_table(
                _row_attr(row, "table_name", 2),
                _row_attr(row, "table_type", 3),
            )
        }
        sorted_tables = sorted(tables)
        logger.info(
            "Listed MDB tables via ODBC",
            raw_rows=len(rows),
            user_tables=len(sorted_tables),
            table_types=type_counts,
        )
        if not sorted_tables and rows:
            sample = [
                (_row_attr(r, "table_name", 2), _row_attr(r, "table_type", 3))
                for r in rows[:10]
            ]
            logger.error(
                "ODBC cursor.tables() returned rows but zero matched user TABLE filter",
                table_types=type_counts,
                sample=sample,
            )
        return sorted_tables
    except pyodbc.Error as exc:
        if not is_mdbtools or not mdb_path:
            raise
        logger.warning(
            "ODBC cursor.tables() failed under MDBTools; falling back to mdb-tables CLI",
            error=str(exc),
        )
        out = subprocess.check_output(["mdb-tables", "-1", mdb_path], text=True)
        return sorted(
            t.strip()
            for t in out.splitlines()
            if t.strip() and not t.strip().startswith(("MSys", "~"))
        )


def _parse_mdbtools_schema(
    mdb_path: str,
) -> tuple[dict[str, list[ColumnSchema]], dict[str, list[str]], bool]:
    """Parses exact-cased columns via `mdb-schema` and primary keys via `mdb-schema ... postgres`."""
    cols_by_table: dict[str, list[ColumnSchema]] = {}
    pks_by_table_lower: dict[str, list[str]] = {}
    schema_loaded = False

    try:
        access_ddl = subprocess.check_output(["mdb-schema", mdb_path], text=True)
        schema_loaded = True
        current_table: str | None = None
        ordinal = 0
        for line in access_ddl.splitlines():
            tbl_match = re.match(r'^\s*CREATE\s+TABLE\s+\[([^\]]+)\]', line, flags=re.IGNORECASE)
            if tbl_match:
                current_table = tbl_match.group(1)
                cols_by_table.setdefault(current_table, [])
                ordinal = 0
                continue
            if current_table is not None:
                if line.strip().startswith(");"):
                    current_table = None
                    continue
                col_match = re.match(r'^\s*\[([^\]]+)\]\s+(.+?)(?:,\s*)?$', line)
                if col_match:
                    ordinal += 1
                    col_name = col_match.group(1)
                    raw_type_spec = col_match.group(2).strip()
                    nullable = "NOT NULL" not in raw_type_spec.upper()
                    clean_type = re.sub(r"\s+NOT\s+NULL\b", "", raw_type_spec, flags=re.IGNORECASE).strip()
                    base_type = clean_type.split("(")[0].strip()
                    pg_type = map_access_type_to_pg(base_type)
                    cols_by_table[current_table].append(
                        ColumnSchema(
                            name=col_name,
                            access_type=base_type,
                            pg_type=pg_type,
                            nullable=nullable,
                            ordinal_position=ordinal,
                        )
                    )
    except (FileNotFoundError, subprocess.CalledProcessError) as exc:
        logger.debug("mdb-schema column introspection unavailable", error=str(exc))

    try:
        pg_ddl = subprocess.check_output(["mdb-schema", mdb_path, "postgres"], text=True)
        for line in pg_ddl.splitlines():
            pk_match = re.match(
                r'^\s*ALTER\s+TABLE\s+"([^"]+)"\s+ADD\s+CONSTRAINT\s+"[^"]+"\s+PRIMARY\s+KEY\s*\(([^)]+)\)',
                line,
                flags=re.IGNORECASE,
            )
            if pk_match:
                tbl_lower = pk_match.group(1).lower()
                pk_cols_raw = [
                    c.strip().strip('"').lower()
                    for c in pk_match.group(2).split(",")
                    if c.strip()
                ]
                if pk_cols_raw:
                    pks_by_table_lower[tbl_lower] = pk_cols_raw
    except (FileNotFoundError, subprocess.CalledProcessError) as exc:
        logger.debug("mdb-schema postgres PK extraction unavailable", error=str(exc))

    # Map lowercased PK table/column names back to exact case-sensitive names
    exact_pks: dict[str, list[str]] = {}
    for tbl_name, cols in cols_by_table.items():
        raw_pks = pks_by_table_lower.get(tbl_name.lower())
        if not raw_pks:
            continue
        col_case_map = {c.name.lower(): c.name for c in cols}
        exact_pks[tbl_name] = [col_case_map.get(p, p) for p in raw_pks]

    return cols_by_table, exact_pks, schema_loaded


def _extract_pk_columns(
    cursor: Any,
    table_name: str,
    is_mdbtools: bool = False,
    mdbtools_pks: dict[str, list[str]] | None = None,
    mdbtools_schema_loaded: bool = False,
) -> list[str]:
    if is_mdbtools:
        if mdbtools_schema_loaded:
            return (mdbtools_pks or {}).get(table_name, [])
        if mdbtools_pks and table_name in mdbtools_pks:
            return mdbtools_pks[table_name]
        # Never call cursor.statistics() on libmdbodbc — its SQLStatistics implementation segfaults.
        if hasattr(cursor, "primaryKeys"):
            try:
                raw_pks = cursor.primaryKeys(table=table_name)
                pk_rows = raw_pks.fetchall() if hasattr(raw_pks, "fetchall") else list(raw_pks)
                if pk_rows:
                    ordered = sorted(
                        pk_rows,
                        key=lambda r: int(_row_attr(r, "key_seq", 4, 0) or 0),
                    )
                    cols = [
                        str(_row_attr(r, "column_name", 3))
                        for r in ordered
                        if _row_attr(r, "column_name", 3)
                    ]
                    if cols:
                        return cols
            except Exception:
                pass
        return []

    if hasattr(cursor, "primaryKeys"):
        try:
            raw_pks = cursor.primaryKeys(table=table_name)
            pk_rows = raw_pks.fetchall() if hasattr(raw_pks, "fetchall") else list(raw_pks)
            if pk_rows:
                ordered = sorted(
                    pk_rows,
                    key=lambda r: int(_row_attr(r, "key_seq", 4, 0) or 0),
                )
                cols = [
                    str(_row_attr(r, "column_name", 3))
                    for r in ordered
                    if _row_attr(r, "column_name", 3)
                ]
                if cols:
                    return cols
        except pyodbc.Error:
            pass
        except Exception:
            pass

    if not hasattr(cursor, "statistics"):
        return []

    try:
        raw_stats = cursor.statistics(table=table_name, unique=True, quick=True)
        stat_rows = raw_stats.fetchall() if hasattr(raw_stats, "fetchall") else list(raw_stats)
    except TypeError:
        try:
            raw_stats = cursor.statistics(table=table_name)
            stat_rows = raw_stats.fetchall() if hasattr(raw_stats, "fetchall") else list(raw_stats)
        except pyodbc.Error:
            return []
        except Exception:
            return []
    except pyodbc.Error:
        return []
    except Exception:
        return []

    indexes: dict[str, list[tuple[int, str]]] = {}
    for row in stat_rows:
        non_unique = _row_attr(row, "non_unique", 3, 1)
        idx_name = _row_attr(row, "index_name", 5)
        col_name = _row_attr(row, "column_name", 8)
        ordinal = _row_attr(row, "ordinal_position", 7, 0)
        if not idx_name or not col_name or non_unique not in (0, False):
            continue
        indexes.setdefault(str(idx_name), []).append((int(ordinal or 0), str(col_name)))

    if not indexes:
        return []

    for preferred in ("primarykey", "primary"):
        for idx_name, items in indexes.items():
            if idx_name.lower() == preferred:
                return [col for _, col in sorted(items, key=lambda x: x[0])]

    return []


def _extract_columns(
    cursor: Any,
    table_name: str,
    is_mdbtools: bool,
    mdbtools_cols: dict[str, list[ColumnSchema]],
) -> list[ColumnSchema]:
    if is_mdbtools and table_name in mdbtools_cols:
        return list(mdbtools_cols[table_name])

    try:
        raw_cols = cursor.columns(table=table_name)
        col_rows = raw_cols.fetchall() if hasattr(raw_cols, "fetchall") else list(raw_cols)
    except pyodbc.Error:
        if is_mdbtools and table_name in mdbtools_cols:
            return list(mdbtools_cols[table_name])
        raise

    columns: list[ColumnSchema] = []
    seen_cols: set[str] = set()
    for pos, crow in enumerate(col_rows, start=1):
        raw_name = str(_row_attr(crow, "column_name", 3) or "").replace("\x00", "")
        if not raw_name or raw_name in seen_cols:
            continue
        seen_cols.add(raw_name)
        sql_code = _row_attr(crow, "data_type", 4)
        type_name = str(_row_attr(crow, "type_name", 5) or "")
        nullable_flag = _row_attr(crow, "nullable", 10, 1)
        raw_ord = _row_attr(crow, "ordinal_position", 16, pos)
        try:
            ordinal = int(raw_ord) if raw_ord is not None else pos
        except (TypeError, ValueError):
            ordinal = pos
        pg_type = map_access_type_to_pg(type_name, sql_code)
        columns.append(
            ColumnSchema(
                name=raw_name,
                access_type=type_name or str(sql_code or ""),
                pg_type=pg_type,
                nullable=(nullable_flag != 0),
                ordinal_position=ordinal,
            )
        )

    columns.sort(key=lambda c: c.ordinal_position)
    return columns


_READ_INDEX_COLUMNS: frozenset[str] = frozenset(
    {
        "Bill_ID",
        "CUSTOMER_ID",
        "Customer_ID",
        "BILL_DATE",
        "Receipt_Date",
        "Receipt_ID",
        "RG_ID",
        "LR_ID",
        "LR_Id",
        "City_ID",
        "City_Id",
        "Item_ID",
    }
)


def _make_index_name(table_name: str, col_name: str) -> str:
    digest = hashlib.md5(f"{table_name}\x00{col_name}".encode("utf-8")).hexdigest()[:6]
    prefix = re.sub(r"[^A-Za-z0-9_]+", "_", f"idx_{table_name}_{col_name}").strip("_")[:56]
    return f"{prefix}_{digest}"


def introspect_mdb(
    mdb_conn: Any,
    mdb_path: str | None = None,
    is_mdbtools: bool = False,
) -> list[TableSchema]:
    """Introspects all non-system Access tables, columns, and primary keys."""
    mdbtools_cols: dict[str, list[ColumnSchema]] = {}
    mdbtools_pks: dict[str, list[str]] = {}
    mdbtools_schema_loaded = False
    if is_mdbtools and mdb_path:
        mdbtools_cols, mdbtools_pks, mdbtools_schema_loaded = _parse_mdbtools_schema(mdb_path)

    cursor = mdb_conn.cursor()
    try:
        table_names = _list_user_tables(cursor, mdb_path=mdb_path, is_mdbtools=is_mdbtools)

        catalog: list[TableSchema] = []
        for table_name in table_names:
            columns = _extract_columns(
                cursor,
                table_name=table_name,
                is_mdbtools=is_mdbtools,
                mdbtools_cols=mdbtools_cols,
            )
            if not columns:
                logger.warning("Skipping Access table with no introspected columns", table=table_name)
                continue
            pk_cols = _extract_pk_columns(
                cursor,
                table_name=table_name,
                is_mdbtools=is_mdbtools,
                mdbtools_pks=mdbtools_pks,
                mdbtools_schema_loaded=mdbtools_schema_loaded,
            )
            valid_col_names = {c.name for c in columns}
            pk_cols = list(dict.fromkeys(c for c in pk_cols if c in valid_col_names))

            catalog.append(
                TableSchema(
                    name=table_name,
                    columns=columns,
                    pk_columns=pk_cols,
                )
            )
        if not catalog:
            raise RuntimeError(
                f"Introspected 0 user tables from MDB ({mdb_path or 'unknown'}); "
                "refusing to mark empty sync as SUCCESS"
            )
        return catalog
    finally:
        try:
            cursor.close()
        except Exception:
            pass


async def ensure_pg_schema(pg_conn: AsyncConnection, catalog: list[TableSchema]) -> dict[str, int]:
    """Creates missing tables, runs additive ALTER TABLE ADD COLUMN IF NOT EXISTS, and ensures read indexes."""
    await pg_conn.execute(text("SET LOCAL statement_timeout = '300000'"))
    existing_rows = (
        await pg_conn.execute(
            text(
                """
                SELECT table_name, column_name
                FROM information_schema.columns
                WHERE table_schema = 'public'
                """
            )
        )
    ).fetchall()

    existing_cols_by_table: dict[str, set[str]] = {}
    for tbl_name, col_name in existing_rows:
        existing_cols_by_table.setdefault(tbl_name, set()).add(col_name)

    existing_tables = {
        r[0]
        for r in (
            await pg_conn.execute(
                text(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
                    """
                )
            )
        ).fetchall()
    }

    tables_created = 0
    columns_added = 0

    for table in catalog:
        q_table = f"public.{quote_ident(table.name)}"
        if table.name not in existing_tables:
            pk_set = set(table.pk_columns)
            col_defs = []
            for col in table.columns:
                null_sql = " NOT NULL" if col.name in pk_set else ""
                col_defs.append(f"{quote_ident(col.name)} {col.pg_type}{null_sql}")

            if table.pk_columns:
                pk_list = ", ".join(quote_ident(c) for c in table.pk_columns)
                col_defs.append(f"PRIMARY KEY ({pk_list})")

            ddl = f"CREATE TABLE {q_table} ({', '.join(col_defs)})"
            await pg_conn.execute(text(ddl))
            tables_created += 1
            logger.info(
                "Created mirror table in PostgreSQL",
                table=table.name,
                columns=len(table.columns),
                pk=table.pk_columns,
            )
        else:
            existing_cols = existing_cols_by_table.get(table.name, set())
            for col in table.columns:
                if col.name not in existing_cols:
                    ddl = (
                        f"ALTER TABLE {q_table} "
                        f"ADD COLUMN IF NOT EXISTS {quote_ident(col.name)} {col.pg_type}"
                    )
                    await pg_conn.execute(text(ddl))
                    columns_added += 1
                    logger.info(
                        "Added new column to mirror table",
                        table=table.name,
                        column=col.name,
                        pg_type=col.pg_type,
                    )

        single_pk = table.pk_columns[0] if len(table.pk_columns) == 1 else None
        for col in table.columns:
            if col.name in _READ_INDEX_COLUMNS and col.name != single_pk:
                idx_name = quote_ident(_make_index_name(table.name, col.name))
                await pg_conn.execute(
                    text(f"CREATE INDEX IF NOT EXISTS {idx_name} ON {q_table} ({quote_ident(col.name)})")
                )

    return {"tables_created": tables_created, "columns_added": columns_added}
