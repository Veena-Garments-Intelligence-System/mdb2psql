from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import math
import struct
import time
from typing import Any, Callable, Iterable

from psycopg2.extras import Json, execute_values
from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.mdb_sync.core.introspector import (
    ColumnSchema,
    TableSchema,
    format_mdb_ident,
    quote_ident,
)
from src.mdb_sync.logging_config import get_logger
from src.mdb_sync.utils.metrics import (
    REPLICATION_CYCLE_DURATION,
    REPLICATOR_ROWS_CHANGED_TOTAL,
    REPLICATOR_TABLES_SYNCED,
)

logger = get_logger(__name__)

_NON_TEXT_PG_TYPES = frozenset(
    {
        "BIGINT",
        "INTEGER",
        "DOUBLE PRECISION",
        "NUMERIC(19,4)",
        "TIMESTAMP WITHOUT TIME ZONE",
        "BOOLEAN",
    }
)


@dataclass(frozen=True)
class TableSyncResult:
    table: str
    inserted: int
    updated: int
    deleted: int
    total_rows: int
    duration_ms: float


def _encode_value_for_hash(val: Any) -> bytes:
    if val is None:
        return b"\x00"
    if isinstance(val, bool):
        return b"\x01\x01" if val else b"\x01\x00"
    if isinstance(val, int):
        return b"\x02" + str(val).encode("ascii")
    if isinstance(val, float):
        if math.isnan(val):
            return b"\x03NaN"
        return b"\x03" + struct.pack("!d", val)
    if isinstance(val, Decimal):
        return b"\x04" + str(val.normalize()).encode("ascii")
    if isinstance(val, datetime):
        return b"\x05" + val.isoformat().encode("ascii")
    if isinstance(val, date):
        return b"\x06" + val.isoformat().encode("ascii")
    if isinstance(val, (bytes, bytearray, memoryview)):
        return b"\x07" + bytes(val)
    return b"\x08" + str(val).encode("utf-8")


def compute_row_hash(row: tuple[Any, ...]) -> bytes:
    """Computes a 128-bit BLAKE2b hash over exact type-tagged raw row values."""
    hasher = hashlib.blake2b(digest_size=16)
    for val in row:
        encoded = _encode_value_for_hash(val)
        hasher.update(struct.pack("!I", len(encoded)))
        hasher.update(encoded)
    return hasher.digest()


def compute_pk_hash(pk_vals: tuple[Any, ...]) -> bytes:
    """Computes a 128-bit BLAKE2b hash for primary key values."""
    return compute_row_hash(pk_vals)


def compute_multiset_hash(row_hashes: Iterable[bytes]) -> bytes:
    """Computes an order-independent 128-bit multiset digest sensitive to duplicates."""
    mod = 1 << 128
    sum128 = 0
    xor128 = 0
    count = 0
    for rh in row_hashes:
        num = int.from_bytes(rh, "big")
        sum128 = (sum128 + num) % mod
        xor128 ^= num
        count += 1
    hasher = hashlib.blake2b(digest_size=16)
    hasher.update(struct.pack("!Q", count))
    hasher.update(sum128.to_bytes(16, "big"))
    hasher.update(xor128.to_bytes(16, "big"))
    return hasher.digest()


def _coerce_driver_value(val: Any, col: ColumnSchema) -> Any:
    """Coerces driver-specific encodings (e.g. Access -1/0 BIT) without mutating raw strings/numbers."""
    if val is None:
        return None
    if col.pg_type == "BOOLEAN":
        if isinstance(val, bool):
            return val
        if isinstance(val, int):
            return val != 0
        if isinstance(val, str):
            s = val.strip().lower()
            if s == "":
                return None
            return s in ("1", "-1", "true", "t", "yes", "y")
        return bool(val)
    if col.pg_type in _NON_TEXT_PG_TYPES and isinstance(val, str) and val == "":
        return None
    if col.pg_type == "BYTEA" and isinstance(val, memoryview):
        return bytes(val)
    return val


def _json_safe_pk(val: Any) -> Any:
    if isinstance(val, (datetime, date)):
        return val.isoformat()
    if isinstance(val, Decimal):
        return str(val)
    if isinstance(val, (bytes, bytearray, memoryview)):
        return bytes(val).hex()
    return val


def _pk_sort_key(pk_val: Any) -> tuple[int, Any]:
    if pk_val is None:
        return (0, "")
    if isinstance(pk_val, (int, float, Decimal)):
        return (1, pk_val)
    return (2, str(pk_val))


class PureMirrorReplicator:
    """Sequential, per-table transactional 1:1 MDB-to-PostgreSQL replicator."""

    def __init__(
        self,
        engine: Engine,
        batch_size: int = 1000,
        reconcile_tail_window: int = 5000,
    ):
        self.engine = engine
        self.batch_size = batch_size
        self.reconcile_tail_window = reconcile_tail_window

    def _fetch_mdb_rows(
        self,
        mdb_conn: Any,
        query: str,
        params: tuple[Any, ...] = (),
        columns: list[ColumnSchema] | None = None,
    ) -> list[tuple[Any, ...]]:
        cursor = mdb_conn.cursor()
        try:
            cursor.execute(query, params)
            rows = cursor.fetchall()
            if columns is None:
                return [tuple(r) for r in rows]
            return [
                tuple(_coerce_driver_value(val, col) for val, col in zip(row, columns))
                for row in rows
            ]
        finally:
            try:
                cursor.close()
            except Exception:
                pass

    def _replicate_single_pk_table(
        self,
        pg_conn: Any,
        mdb_conn: Any,
        table: TableSchema,
        is_mdbtools: bool,
    ) -> TableSyncResult:
        t0 = time.monotonic()
        pk_name = table.pk_columns[0]
        pk_idx = next(i for i, c in enumerate(table.columns) if c.name == pk_name)
        pk_col_schema = table.columns[pk_idx]
        is_int_pk = pk_col_schema.pg_type in ("BIGINT", "INTEGER")

        mdb_table_ref = format_mdb_ident(table.name, is_mdbtools)
        mdb_col_refs = ", ".join(format_mdb_ident(c.name, is_mdbtools) for c in table.columns)
        mdb_pk_ref = format_mdb_ident(pk_name, is_mdbtools)

        state_row = pg_conn.execute(
            text(
                """
                SELECT last_max_pk, last_reconcile_pk
                FROM _mdb_rep.table_state
                WHERE table_name = :t
                """
            ),
            {"t": table.name},
        ).fetchone()
        last_max_pk = state_row[0] if state_row else None
        last_reconcile_pk = state_row[1] if state_row else None

        raw_cur = pg_conn.connection.dbapi_connection.cursor()
        raw_cur.execute(
            "SELECT pk_hash, pk_values, row_hash FROM _mdb_rep.row_hashes WHERE table_name = %s",
            (table.name,),
        )
        stored_hashes: dict[bytes, tuple[Any, bytes]] = {
            bytes(r[0]): (r[1], bytes(r[2])) for r in raw_cur.fetchall()
        }

        scanned_rows: dict[bytes, tuple[Any, tuple[Any, ...], bytes]] = {}
        new_max_pk: Any = last_max_pk
        new_reconcile_pk: Any = last_reconcile_pk

        use_full_scan = is_mdbtools or last_max_pk is None or not is_int_pk
        if use_full_scan:
            order_clause = "" if is_mdbtools else f" ORDER BY {mdb_pk_ref} ASC"
            rows = self._fetch_mdb_rows(
                mdb_conn,
                f"SELECT {mdb_col_refs} FROM {mdb_table_ref}{order_clause}",
                columns=table.columns,
            )
            if is_mdbtools:
                rows.sort(key=lambda r: _pk_sort_key(r[pk_idx]))

            for row in rows:
                pk_val = row[pk_idx]
                pk_hash = compute_pk_hash((pk_val,))
                row_hash = compute_row_hash(row)
                scanned_rows[pk_hash] = (pk_val, row, row_hash)
            if rows:
                new_max_pk = str(max(rows, key=lambda r: _pk_sort_key(r[pk_idx]))[pk_idx])
            live_pk_hashes = set(scanned_rows.keys())
            total_rows = len(rows)
        else:
            pk_only_rows = self._fetch_mdb_rows(
                mdb_conn,
                f"SELECT {mdb_pk_ref} FROM {mdb_table_ref}",
                columns=[pk_col_schema],
            )
            live_pk_hashes = {compute_pk_hash((r[0],)) for r in pk_only_rows}
            total_rows = len(pk_only_rows)

            last_max_int = int(float(str(last_max_pk)))
            tail_start = max(0, last_max_int - self.reconcile_tail_window)

            tail_rows = self._fetch_mdb_rows(
                mdb_conn,
                f"SELECT {mdb_col_refs} FROM {mdb_table_ref} WHERE {mdb_pk_ref} > ? ORDER BY {mdb_pk_ref} ASC",
                params=(tail_start,),
                columns=table.columns,
            )
            for row in tail_rows:
                pk_val = row[pk_idx]
                pk_hash = compute_pk_hash((pk_val,))
                row_hash = compute_row_hash(row)
                scanned_rows[pk_hash] = (pk_val, row, row_hash)

            if tail_start > 0:
                rec_start = int(float(str(last_reconcile_pk))) if last_reconcile_pk is not None else 0
                hist_rows = self._fetch_mdb_rows(
                    mdb_conn,
                    (
                        f"SELECT {mdb_col_refs} FROM {mdb_table_ref} "
                        f"WHERE {mdb_pk_ref} > ? AND {mdb_pk_ref} <= ? "
                        f"ORDER BY {mdb_pk_ref} ASC"
                    ),
                    params=(rec_start, tail_start),
                    columns=table.columns,
                )
                chunk = hist_rows[: self.reconcile_tail_window]
                for row in chunk:
                    pk_val = row[pk_idx]
                    pk_hash = compute_pk_hash((pk_val,))
                    row_hash = compute_row_hash(row)
                    scanned_rows[pk_hash] = (pk_val, row, row_hash)
                if len(hist_rows) > self.reconcile_tail_window and chunk:
                    new_reconcile_pk = str(chunk[-1][pk_idx])
                else:
                    new_reconcile_pk = None

            if pk_only_rows:
                non_null_pks = [r[0] for r in pk_only_rows if r[0] is not None]
                if non_null_pks:
                    new_max_pk = str(max(non_null_pks))

        deleted_pk_hashes = [h for h in stored_hashes.keys() if h not in live_pk_hashes]
        to_insert: list[tuple[bytes, Any, tuple[Any, ...], bytes]] = []
        to_update: list[tuple[bytes, Any, tuple[Any, ...], bytes]] = []

        for pk_hash, (pk_val, row, row_hash) in scanned_rows.items():
            if pk_hash not in stored_hashes:
                to_insert.append((pk_hash, pk_val, row, row_hash))
            elif stored_hashes[pk_hash][1] != row_hash:
                to_update.append((pk_hash, pk_val, row, row_hash))

        q_table = f"public.{quote_ident(table.name)}"
        q_pk = quote_ident(pk_name)

        if deleted_pk_hashes:
            deleted_pk_vals = [
                bytes.fromhex(stored_hashes[h][0])
                if pk_col_schema.pg_type == "BYTEA" and isinstance(stored_hashes[h][0], str)
                else stored_hashes[h][0]
                for h in deleted_pk_hashes
            ]
            for i in range(0, len(deleted_pk_vals), self.batch_size):
                chunk_vals = deleted_pk_vals[i : i + self.batch_size]
                chunk_hashes = deleted_pk_hashes[i : i + self.batch_size]
                raw_cur.execute(
                    f"DELETE FROM {q_table} WHERE {q_pk} = ANY(%s)",
                    (chunk_vals,),
                )
                raw_cur.execute(
                    "DELETE FROM _mdb_rep.row_hashes WHERE table_name = %s AND pk_hash = ANY(%s)",
                    (table.name, chunk_hashes),
                )

        if to_update:
            non_pk_cols = [c for c in table.columns if c.name != pk_name]
            if non_pk_cols:
                set_clause = ", ".join(
                    f"{quote_ident(c.name)} = v.c{i}::{c.pg_type}"
                    for i, c in enumerate(non_pk_cols)
                )
                v_cols = ", ".join([f"c{i}" for i in range(len(non_pk_cols))] + ["pk"])
                non_pk_indices = [i for i, c in enumerate(table.columns) if c.name != pk_name]
                update_params = [
                    tuple(row[i] for i in non_pk_indices) + (pk_val,)
                    for _, pk_val, row, _ in to_update
                ]
                execute_values(
                    raw_cur,
                    f"UPDATE {q_table} AS t SET {set_clause} "
                    f"FROM (VALUES %s) AS v({v_cols}) "
                    f"WHERE t.{q_pk} = v.pk::{pk_col_schema.pg_type}",
                    update_params,
                    page_size=self.batch_size,
                )
            execute_values(
                raw_cur,
                "UPDATE _mdb_rep.row_hashes AS r SET row_hash = v.rh::bytea "
                "FROM (VALUES %s) AS v(tbl, pkh, rh) "
                "WHERE r.table_name = v.tbl::text AND r.pk_hash = v.pkh::bytea",
                [(table.name, pk_hash, row_hash) for pk_hash, _, _, row_hash in to_update],
                page_size=self.batch_size,
            )

        if to_insert:
            col_list = ", ".join(quote_ident(c.name) for c in table.columns)
            execute_values(
                raw_cur,
                f"INSERT INTO {q_table} ({col_list}) VALUES %s",
                [row for _, _, row, _ in to_insert],
                page_size=self.batch_size,
            )
            execute_values(
                raw_cur,
                """
                INSERT INTO _mdb_rep.row_hashes (table_name, pk_hash, pk_values, row_hash)
                VALUES %s
                ON CONFLICT (table_name, pk_hash)
                DO UPDATE SET pk_values = EXCLUDED.pk_values, row_hash = EXCLUDED.row_hash
                """,
                [
                    (table.name, pk_hash, Json(_json_safe_pk(pk_val)), row_hash)
                    for pk_hash, pk_val, _, row_hash in to_insert
                ],
                page_size=self.batch_size,
            )

        duration_ms = (time.monotonic() - t0) * 1000.0
        pg_conn.execute(
            text(
                """
                INSERT INTO _mdb_rep.table_state (
                    table_name, has_pk, pk_columns, last_max_pk, last_reconcile_pk,
                    row_count, last_synced_at, last_duration_ms, status, last_error
                )
                VALUES (
                    :t, TRUE, CAST(:pks AS jsonb), :max_pk, :rec_pk,
                    :rc, NOW(), :dur, 'SUCCESS', NULL
                )
                ON CONFLICT (table_name) DO UPDATE SET
                    has_pk = EXCLUDED.has_pk,
                    pk_columns = EXCLUDED.pk_columns,
                    last_max_pk = EXCLUDED.last_max_pk,
                    last_reconcile_pk = EXCLUDED.last_reconcile_pk,
                    row_count = EXCLUDED.row_count,
                    last_synced_at = EXCLUDED.last_synced_at,
                    last_duration_ms = EXCLUDED.last_duration_ms,
                    status = 'SUCCESS',
                    last_error = NULL
                """
            ),
            {
                "t": table.name,
                "pks": json.dumps(table.pk_columns),
                "max_pk": new_max_pk,
                "rec_pk": new_reconcile_pk,
                "rc": total_rows,
                "dur": round(duration_ms, 2),
            },
        )

        return TableSyncResult(
            table=table.name,
            inserted=len(to_insert),
            updated=len(to_update),
            deleted=len(deleted_pk_hashes),
            total_rows=total_rows,
            duration_ms=round(duration_ms, 2),
        )

    def _replicate_keyless_or_composite_table(
        self,
        pg_conn: Any,
        mdb_conn: Any,
        table: TableSchema,
        is_mdbtools: bool,
    ) -> TableSyncResult:
        t0 = time.monotonic()
        mdb_table_ref = format_mdb_ident(table.name, is_mdbtools)
        mdb_col_refs = ", ".join(format_mdb_ident(c.name, is_mdbtools) for c in table.columns)

        rows = self._fetch_mdb_rows(
            mdb_conn,
            f"SELECT {mdb_col_refs} FROM {mdb_table_ref}",
            columns=table.columns,
        )
        row_hashes = [compute_row_hash(r) for r in rows]
        table_hash = compute_multiset_hash(row_hashes)
        total_rows = len(rows)

        prev_state = pg_conn.execute(
            text(
                """
                SELECT table_hash, row_count, status
                FROM _mdb_rep.table_state
                WHERE table_name = :t
                """
            ),
            {"t": table.name},
        ).fetchone()

        if (
            prev_state is not None
            and prev_state[0] is not None
            and bytes(prev_state[0]) == table_hash
            and int(prev_state[1]) == total_rows
            and prev_state[2] == "SUCCESS"
        ):
            duration_ms = (time.monotonic() - t0) * 1000.0
            pg_conn.execute(
                text(
                    """
                    UPDATE _mdb_rep.table_state
                    SET last_synced_at = NOW(), last_duration_ms = :dur
                    WHERE table_name = :t
                    """
                ),
                {"t": table.name, "dur": round(duration_ms, 2)},
            )
            return TableSyncResult(
                table=table.name,
                inserted=0,
                updated=0,
                deleted=0,
                total_rows=total_rows,
                duration_ms=round(duration_ms, 2),
            )

        q_table = f"public.{quote_ident(table.name)}"
        raw_cur = pg_conn.connection.dbapi_connection.cursor()
        col_list = ", ".join(quote_ident(c.name) for c in table.columns)

        target_has_rows = pg_conn.execute(
            text(f"SELECT EXISTS (SELECT 1 FROM {q_table} LIMIT 1)")
        ).scalar()

        if not target_has_rows:
            deleted_count = 0
            if rows:
                execute_values(
                    raw_cur,
                    f"INSERT INTO {q_table} ({col_list}) VALUES %s",
                    rows,
                    page_size=self.batch_size,
                )
            inserted_count = total_rows
        else:
            raw_cur.execute(f"CREATE TEMP TABLE _tmp_mirror (LIKE {q_table}) ON COMMIT DROP")

            if rows:
                execute_values(
                    raw_cur,
                    f"INSERT INTO _tmp_mirror ({col_list}) VALUES %s",
                    rows,
                    page_size=self.batch_size,
                )

            s_cols = ", ".join(f"s.{quote_ident(c.name)}" for c in table.columns)
            bare_cols = col_list
            match_expr = " AND ".join(
                f"t.{quote_ident(c.name)} IS NOT DISTINCT FROM s.{quote_ident(c.name)}"
                for c in table.columns
            )

            raw_cur.execute(
                f"""
                WITH target_numbered AS (
                    SELECT ctid AS _ctid,
                           {bare_cols},
                           md5(ROW({bare_cols})::text) AS _row_md5,
                           ROW_NUMBER() OVER (PARTITION BY {bare_cols} ORDER BY ctid) AS _rn
                    FROM {q_table}
                ),
                src_numbered AS (
                    SELECT {bare_cols},
                           md5(ROW({bare_cols})::text) AS _row_md5,
                           ROW_NUMBER() OVER (PARTITION BY {bare_cols} ORDER BY ctid) AS _rn
                    FROM _tmp_mirror
                ),
                to_delete AS (
                    SELECT t._ctid
                    FROM target_numbered t
                    LEFT JOIN src_numbered s
                      ON t._row_md5 = s._row_md5
                     AND t._rn = s._rn
                     AND {match_expr}
                    WHERE s._rn IS NULL
                )
                DELETE FROM {q_table} tgt
                USING to_delete d
                WHERE tgt.ctid = d._ctid
                """
            )
            deleted_count = max(0, raw_cur.rowcount or 0)

            raw_cur.execute(
                f"""
                WITH target_numbered AS (
                    SELECT {bare_cols},
                           md5(ROW({bare_cols})::text) AS _row_md5,
                           ROW_NUMBER() OVER (PARTITION BY {bare_cols} ORDER BY ctid) AS _rn
                    FROM {q_table}
                ),
                src_numbered AS (
                    SELECT {bare_cols},
                           md5(ROW({bare_cols})::text) AS _row_md5,
                           ROW_NUMBER() OVER (PARTITION BY {bare_cols} ORDER BY ctid) AS _rn
                    FROM _tmp_mirror
                )
                INSERT INTO {q_table} ({bare_cols})
                SELECT {s_cols}
                FROM src_numbered s
                LEFT JOIN target_numbered t
                  ON s._row_md5 = t._row_md5
                 AND s._rn = t._rn
                 AND {match_expr}
                WHERE t._rn IS NULL
                """
            )
            inserted_count = max(0, raw_cur.rowcount or 0)

        duration_ms = (time.monotonic() - t0) * 1000.0
        pg_conn.execute(
            text(
                """
                INSERT INTO _mdb_rep.table_state (
                    table_name, has_pk, pk_columns, table_hash, row_count,
                    last_synced_at, last_duration_ms, status, last_error
                )
                VALUES (
                    :t, :has_pk, CAST(:pks AS jsonb), :thash, :rc,
                    NOW(), :dur, 'SUCCESS', NULL
                )
                ON CONFLICT (table_name) DO UPDATE SET
                    has_pk = EXCLUDED.has_pk,
                    pk_columns = EXCLUDED.pk_columns,
                    table_hash = EXCLUDED.table_hash,
                    row_count = EXCLUDED.row_count,
                    last_synced_at = EXCLUDED.last_synced_at,
                    last_duration_ms = EXCLUDED.last_duration_ms,
                    status = 'SUCCESS',
                    last_error = NULL
                """
            ),
            {
                "t": table.name,
                "has_pk": len(table.pk_columns) > 0,
                "pks": json.dumps(table.pk_columns),
                "thash": table_hash,
                "rc": total_rows,
                "dur": round(duration_ms, 2),
            },
        )

        return TableSyncResult(
            table=table.name,
            inserted=inserted_count,
            updated=0,
            deleted=deleted_count,
            total_rows=total_rows,
            duration_ms=round(duration_ms, 2),
        )

    def replicate_table(
        self,
        mdb_conn: Any,
        table: TableSchema,
        is_mdbtools: bool,
    ) -> TableSyncResult:
        """Replicates a single table atomically inside a single PostgreSQL transaction."""
        with self.engine.begin() as pg_conn:
            pg_conn.execute(text("SET LOCAL statement_timeout = '300000'"))
            if len(table.pk_columns) == 1:
                result = self._replicate_single_pk_table(pg_conn, mdb_conn, table, is_mdbtools)
            else:
                result = self._replicate_keyless_or_composite_table(
                    pg_conn, mdb_conn, table, is_mdbtools
                )

        if result.inserted:
            REPLICATOR_ROWS_CHANGED_TOTAL.labels(table=table.name, operation="insert").inc(result.inserted)
        if result.updated:
            REPLICATOR_ROWS_CHANGED_TOTAL.labels(table=table.name, operation="update").inc(result.updated)
        if result.deleted:
            REPLICATOR_ROWS_CHANGED_TOTAL.labels(table=table.name, operation="delete").inc(result.deleted)

        return result

    def replicate_all(
        self,
        mdb_conn: Any,
        catalog: list[TableSchema],
        is_mdbtools: bool = False,
        stop_check: Callable[[], bool] | None = None,
    ) -> list[TableSyncResult]:
        """Sequentially replicates every table in catalog, committing each table atomically."""
        cycle_start = time.monotonic()
        results: list[TableSyncResult] = []

        for table in catalog:
            if stop_check and stop_check():
                logger.warning("Stop requested mid-cycle; halting remaining tables")
                break
            res = self.replicate_table(mdb_conn, table, is_mdbtools=is_mdbtools)
            results.append(res)
            if res.inserted or res.updated or res.deleted:
                logger.info(
                    "Table replicated",
                    table=res.table,
                    inserted=res.inserted,
                    updated=res.updated,
                    deleted=res.deleted,
                    total_rows=res.total_rows,
                    duration_ms=res.duration_ms,
                )

        REPLICATOR_TABLES_SYNCED.set(len(results))
        REPLICATION_CYCLE_DURATION.observe(time.monotonic() - cycle_start)
        return results
