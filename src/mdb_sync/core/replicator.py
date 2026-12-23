import asyncio
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import json
import math
import os
import random
import struct
import tempfile
import time
from typing import Any, AsyncIterator, Awaitable, Callable, Iterable, TypeVar

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from src.mdb_sync.config import settings
from src.mdb_sync.core.introspector import (
    ColumnSchema,
    TableSchema,
    format_mdb_ident,
    quote_ident,
)
from src.mdb_sync.logging_config import get_logger
from src.mdb_sync.utils.errors import (
    DeduplicatedErrorLogger,
    ErrorKind,
    classify_error,
    is_schema_drift_error,
    is_timeout_error,
    should_reset_pool_on_error,
    summarize_error,
)
from src.mdb_sync.utils.health import scheduler_state
from src.mdb_sync.utils.metrics import (
    REPLICATION_CYCLE_DURATION,
    REPLICATOR_ROWS_CHANGED_TOTAL,
    REPLICATOR_TABLES_SYNCED,
)

logger = get_logger(__name__)
_T = TypeVar("_T")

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
        norm_f = 0.0 if val == 0.0 else val
        return b"\x03" + struct.pack("!d", norm_f)
    if isinstance(val, Decimal):
        norm_d = Decimal("0") if val == 0 else val.normalize()
        return b"\x04" + format(norm_d, "f").encode("ascii")
    if isinstance(val, datetime):
        dt = val.replace(tzinfo=None) if val.tzinfo is not None else val
        return b"\x05" + dt.isoformat(timespec="microseconds").encode("ascii")
    if isinstance(val, date):
        return b"\x06" + val.isoformat().encode("ascii")
    if isinstance(val, (bytes, bytearray, memoryview)):
        return b"\x07" + bytes(val)
    cleaned = str(val).replace("\x00", "").replace("\r\n", "\n").replace("\r", "\n").strip()
    return b"\x08" + cleaned.encode("utf-8")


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
    """Coerces driver-specific encodings into strict Python types compatible with asyncpg COPY."""
    if val is None:
        return None
    if col.pg_type in _NON_TEXT_PG_TYPES and isinstance(val, str) and val == "":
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
    if col.pg_type in ("BIGINT", "INTEGER"):
        if isinstance(val, bool):
            return int(val)
        if isinstance(val, int):
            return val
        return int(val)
    if col.pg_type == "DOUBLE PRECISION":
        return float(val)
    if col.pg_type == "NUMERIC(19,4)":
        if isinstance(val, Decimal):
            return val
        return Decimal(str(val))
    if col.pg_type == "TIMESTAMP WITHOUT TIME ZONE":
        if isinstance(val, datetime):
            return val.replace(tzinfo=None) if val.tzinfo is not None else val
        if isinstance(val, date):
            return datetime(val.year, val.month, val.day)
        if isinstance(val, str):
            return datetime.fromisoformat(val.strip())
        return val
    if col.pg_type == "BYTEA":
        if isinstance(val, bytes):
            return val
        if isinstance(val, (bytearray, memoryview)):
            return bytes(val)
        return bytes(val)
    if col.pg_type == "TEXT" and not isinstance(val, str):
        return str(val)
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


def _parse_asyncpg_rowcount(status: str | None) -> int:
    if not status:
        return 0
    parts = status.strip().split()
    if parts and parts[-1].isdigit():
        return int(parts[-1])
    return 0


def atomic_write_json(path: str, payload: dict[str, Any]) -> None:
    """Atomically writes JSON using temp file + fsync + os.replace."""
    resolved = os.path.expanduser(path)
    parent = os.path.dirname(resolved)
    if parent:
        os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".checkpoint_", suffix=".tmp", dir=parent or ".")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, resolved)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


class CheckpointStore:
    """Crash-safe local checkpoint tracking committed tables, watermarks, and schema stat."""

    def __init__(self, path: str | None = None):
        self.path = os.path.expanduser(path) if path else None
        self.data: dict[str, Any] = self._load()

    def _empty(self) -> dict[str, Any]:
        return {
            "in_progress": False,
            "mdb_stat": None,
            "last_committed_table": None,
            "committed_tables": {},
            "schema_verified_stat": None,
            "updated_at": None,
        }

    def _load(self) -> dict[str, Any]:
        if not self.path or not os.path.exists(self.path):
            return self._empty()
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
            if not isinstance(raw, dict):
                return self._empty()
            base = self._empty()
            base.update(raw)
            if not isinstance(base.get("committed_tables"), dict):
                base["committed_tables"] = {}
            return base
        except Exception as exc:
            logger.warning("Corrupted local checkpoint ignored", path=self.path, error=str(exc))
            return self._empty()

    def _flush(self) -> None:
        if not self.path:
            return
        self.data["updated_at"] = datetime.now(timezone.utc).isoformat()
        atomic_write_json(self.path, self.data)

    def begin_cycle(self, mdb_stat: tuple[int, int] | None) -> None:
        stat_list = list(mdb_stat) if mdb_stat is not None else None
        if not (self.data.get("in_progress") and self.data.get("mdb_stat") == stat_list):
            self.data["in_progress"] = True
            self.data["mdb_stat"] = stat_list
            self.data["last_committed_table"] = None
            self.data["committed_tables"] = {}
            self._flush()

    def record_table_committed(
        self,
        table_name: str,
        *,
        row_count: int,
        last_max_pk: str | None = None,
    ) -> None:
        committed = self.data.setdefault("committed_tables", {})
        committed[table_name] = {
            "row_count": row_count,
            "last_max_pk": last_max_pk,
            "committed_at": datetime.now(timezone.utc).isoformat(),
        }
        self.data["last_committed_table"] = table_name
        self._flush()

    def mark_schema_verified(self, mdb_stat: tuple[int, int] | None) -> None:
        self.data["schema_verified_stat"] = list(mdb_stat) if mdb_stat is not None else None
        self._flush()

    def invalidate_schema_cache(self) -> None:
        self.data["schema_verified_stat"] = None
        self._flush()

    def finish_cycle(self, mdb_stat: tuple[int, int] | None) -> None:
        self.data["in_progress"] = False
        self.data["mdb_stat"] = list(mdb_stat) if mdb_stat is not None else None
        self._flush()


class PureMirrorReplicator:
    """Async per-table transactional 1:1 MDB-to-PostgreSQL replicator using asyncpg."""

    def __init__(
        self,
        engine: AsyncEngine,
        batch_size: int = 1000,
        reconcile_tail_window: int = 5000,
        *,
        engine_getter: Callable[[], AsyncEngine] | None = None,
        on_transient_sink_error: Callable[[], Awaitable[Any]] | None = None,
        retry_backoffs: tuple[float, ...] | None = None,
        timeout_retries: int | None = None,
        copy_batch_size: int | None = None,
        copy_timeout_seconds: float | None = None,
        error_logger: DeduplicatedErrorLogger | None = None,
    ):
        self.engine = engine
        self._engine_getter = engine_getter
        self._on_transient_sink_error = on_transient_sink_error
        self.retry_backoffs = (
            retry_backoffs if retry_backoffs is not None else settings.TABLE_RETRY_BACKOFFS
        )
        self.timeout_retries = (
            timeout_retries if timeout_retries is not None else settings.TABLE_TIMEOUT_RETRIES
        )
        self.copy_batch_size = (
            copy_batch_size if copy_batch_size is not None else settings.COPY_BATCH_SIZE
        )
        self.copy_timeout_seconds = (
            copy_timeout_seconds
            if copy_timeout_seconds is not None
            else settings.DB_COPY_TIMEOUT_SECONDS
        )
        self.error_logger = error_logger or DeduplicatedErrorLogger(settings.ERROR_LOG_COOLDOWN_SECONDS)
        self.batch_size = batch_size
        self.reconcile_tail_window = reconcile_tail_window

    def _active_engine(self) -> AsyncEngine:
        if self._engine_getter is not None:
            self.engine = self._engine_getter()
        return self.engine

    async def _iter_mdb_batches(
        self,
        mdb_conn: Any,
        query: str,
        params: tuple[Any, ...] = (),
        columns: list[ColumnSchema] | None = None,
    ) -> AsyncIterator[list[tuple[Any, ...]]]:
        """Stream rows from Access ODBC cursor in batches without materializing whole tables."""
        cursor = mdb_conn.cursor()
        try:
            cursor.execute(query, params)
            if hasattr(cursor, "fetchmany"):
                while True:
                    batch = cursor.fetchmany(self.batch_size)
                    if not batch:
                        break
                    if columns is None:
                        yield [tuple(r) for r in batch]
                    else:
                        yield [
                            tuple(_coerce_driver_value(val, col) for val, col in zip(row, columns))
                            for row in batch
                        ]
                    await asyncio.sleep(0)
            else:
                rows = cursor.fetchall()
                if rows:
                    if columns is None:
                        yield [tuple(r) for r in rows]
                    else:
                        yield [
                            tuple(_coerce_driver_value(val, col) for val, col in zip(row, columns))
                            for row in rows
                        ]
        finally:
            try:
                cursor.close()
            except Exception:
                pass

    async def _fetch_mdb_rows(
        self,
        mdb_conn: Any,
        query: str,
        params: tuple[Any, ...] = (),
        columns: list[ColumnSchema] | None = None,
    ) -> list[tuple[Any, ...]]:
        out: list[tuple[Any, ...]] = []
        async for batch in self._iter_mdb_batches(mdb_conn, query, params=params, columns=columns):
            out.extend(batch)
        return out

    @staticmethod
    async def _get_raw_asyncpg_conn(pg_conn: AsyncConnection) -> Any:
        raw_wrapper = await pg_conn.get_raw_connection()
        return raw_wrapper.driver_connection

    async def _copy_records_chunked(
        self,
        raw_conn: Any,
        table_name: str,
        records: list[tuple[Any, ...]],
        columns: list[str],
        *,
        schema_name: str | None = None,
        stop_check: Callable[[], bool] | None = None,
    ) -> None:
        """Streams records via asyncpg COPY IN in bounded chunks with an explicit timeout."""
        if not records:
            return
        chunk_size = max(1, int(self.copy_batch_size))
        timeout = (
            float(self.copy_timeout_seconds)
            if self.copy_timeout_seconds is not None and self.copy_timeout_seconds > 0
            else None
        )
        for i in range(0, len(records), chunk_size):
            if stop_check and stop_check():
                raise RuntimeError(f"Stop requested during chunked COPY into {table_name}")
            chunk = records[i : i + chunk_size]
            kwargs: dict[str, Any] = {
                "records": chunk,
                "columns": columns,
            }
            if schema_name is not None:
                kwargs["schema_name"] = schema_name
            if timeout is not None:
                kwargs["timeout"] = timeout
            try:
                await raw_conn.copy_records_to_table(table_name, **kwargs)
            except TypeError:
                # Compatibility fallback for minimal test doubles without timeout kwarg.
                kwargs.pop("timeout", None)
                await raw_conn.copy_records_to_table(table_name, **kwargs)

    async def _exec_with_timeout(
        self,
        raw_conn: Any,
        query: str,
        *args: Any,
    ) -> Any:
        """Executes an asyncpg query with explicit copy/sink timeout (safe fallback for mocks)."""
        timeout = (
            float(self.copy_timeout_seconds)
            if self.copy_timeout_seconds is not None and self.copy_timeout_seconds > 0
            else None
        )
        if timeout is None:
            return await raw_conn.execute(query, *args)
        try:
            return await raw_conn.execute(query, *args, timeout=timeout)
        except TypeError:
            return await raw_conn.execute(query, *args)

    async def _sleep_interruptible(
        self,
        seconds: float,
        stop_check: Callable[[], bool] | None = None,
    ) -> bool:
        """Sleeps up to seconds in small steps; returns True if stop_check triggered."""
        if stop_check and stop_check():
            return True
        if seconds <= 0:
            return bool(stop_check and stop_check())
        deadline = time.monotonic() + seconds
        while True:
            if stop_check and stop_check():
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            await asyncio.sleep(min(remaining, 0.25))

    async def _run_sink_step_with_retry(
        self,
        table_name: str,
        step_name: str,
        fn: Callable[[], Awaitable[_T]],
        stop_check: Callable[[], bool] | None = None,
    ) -> _T:
        """Retries transient PostgreSQL sink drops per-table with jittered backoff (2s->5s->10s->30s)."""
        backoffs = self.retry_backoffs
        max_attempts = 1 + len(backoffs)
        timeout_max_attempts = 1 + max(0, int(self.timeout_retries))

        for attempt in range(1, max_attempts + 1):
            try:
                result = await fn()
                if attempt > 1:
                    self.error_logger.clear_state(
                        logger,
                        recovery_event="PostgreSQL sink recovered for table",
                        table=table_name,
                        step=step_name,
                        recovered_after_attempts=attempt,
                    )
                return result
            except Exception as exc:
                if is_schema_drift_error(exc):
                    raise
                kind = classify_error(exc)
                table_timeout = is_timeout_error(exc)
                effective_max_attempts = (
                    min(max_attempts, timeout_max_attempts) if table_timeout else max_attempts
                )
                if kind != ErrorKind.TRANSIENT_SINK or attempt >= effective_max_attempts:
                    if attempt > 1 or kind == ErrorKind.TRANSIENT_SINK:
                        self.error_logger.log_error(
                            logger,
                            key=f"sink:{table_name}:{type(exc).__name__}",
                            event="PostgreSQL sink step exhausted retries",
                            exc=exc,
                            exhausted=True,
                            table=table_name,
                            step=step_name,
                            attempt=attempt,
                            max_attempts=effective_max_attempts,
                            table_timeout=table_timeout,
                        )
                    raise

                base_delay = float(backoffs[attempt - 1])
                cap = float(max(backoffs)) if backoffs else 30.0
                jittered = min(cap, max(0.0, base_delay * random.uniform(0.85, 1.15)))
                scheduler_state.degraded = True
                scheduler_state.degraded_reason = f"{table_name}: {summarize_error(exc)}"

                reset_pool = should_reset_pool_on_error(exc)
                if reset_pool:
                    self.error_logger.log_error(
                        logger,
                        key=f"sink:{type(exc).__name__}",
                        event="Transient PostgreSQL sink drop; resetting pool and retrying table",
                        level="warning",
                        exc=exc,
                        exhausted=False,
                        table=table_name,
                        step=step_name,
                        attempt=attempt,
                        max_attempts=effective_max_attempts,
                        retry_in_seconds=round(jittered, 2),
                    )
                    if self._on_transient_sink_error is not None:
                        try:
                            await self._on_transient_sink_error()
                        except Exception as reset_exc:
                            self.error_logger.log_error(
                                logger,
                                key=f"sink_verify:{type(reset_exc).__name__}",
                                event="PostgreSQL pool verification failed during outage; continuing retry",
                                level="warning",
                                exc=reset_exc,
                                table=table_name,
                            )
                else:
                    self.error_logger.log_error(
                        logger,
                        key=f"sink_timeout:{table_name}:{type(exc).__name__}",
                        event="Table sink step timed out; skipping global pool reset and retrying table",
                        level="warning",
                        exc=exc,
                        exhausted=False,
                        table=table_name,
                        step=step_name,
                        attempt=attempt,
                        max_attempts=effective_max_attempts,
                        retry_in_seconds=round(jittered, 2),
                    )

                if await self._sleep_interruptible(jittered, stop_check=stop_check):
                    raise

        raise RuntimeError(f"Unreachable retry exhaustion for {table_name}")

    async def get_table_states(self) -> dict[str, dict[str, Any]]:
        """Fetches lightweight _mdb_rep.table_state metadata for drift/restart inspection."""
        async def _load() -> dict[str, dict[str, Any]]:
            async with self._active_engine().connect() as pg_conn:
                rows = (
                    await pg_conn.execute(
                        text(
                            """
                            SELECT table_name, last_max_pk, last_reconcile_pk, row_count, status
                            FROM _mdb_rep.table_state
                            """
                        )
                    )
                ).fetchall()
            return {
                str(r[0]): {
                    "last_max_pk": r[1],
                    "last_reconcile_pk": r[2],
                    "row_count": int(r[3]) if r[3] is not None else 0,
                    "status": r[4],
                }
                for r in rows
            }

        return await self._run_sink_step_with_retry("_mdb_rep", "read_table_states", _load)

    async def _replicate_single_pk_table(
        self,
        mdb_conn: Any,
        table: TableSchema,
        is_mdbtools: bool,
        stop_check: Callable[[], bool] | None = None,
    ) -> TableSyncResult:
        t0 = time.monotonic()
        pk_name = table.pk_columns[0]
        pk_idx = next(i for i, c in enumerate(table.columns) if c.name == pk_name)
        pk_col_schema = table.columns[pk_idx]

        mdb_table_ref = format_mdb_ident(table.name, is_mdbtools)
        mdb_col_refs = ", ".join(format_mdb_ident(c.name, is_mdbtools) for c in table.columns)

        # 1. Short read-only PostgreSQL fetch (closed before scanning Access)
        async def _read_remote_state() -> tuple[Any, dict[bytes, tuple[Any, bytes]]]:
            async with self._active_engine().begin() as pg_conn:
                await pg_conn.execute(
                    text(f"SET LOCAL statement_timeout = '{settings.DB_SINK_STATEMENT_TIMEOUT_MS}'")
                )
                state_row = (
                    await pg_conn.execute(
                        text(
                            """
                            SELECT last_max_pk, last_reconcile_pk, row_count, status
                            FROM _mdb_rep.table_state
                            WHERE table_name = :t
                            """
                        ),
                        {"t": table.name},
                    )
                ).fetchone()
                raw_conn = await self._get_raw_asyncpg_conn(pg_conn)
                fetch_timeout = (
                    float(self.copy_timeout_seconds)
                    if self.copy_timeout_seconds is not None and self.copy_timeout_seconds > 0
                    else None
                )
                try:
                    hash_rows = await raw_conn.fetch(
                        "SELECT pk_hash, pk_values, row_hash FROM _mdb_rep.row_hashes WHERE table_name = $1",
                        table.name,
                        timeout=fetch_timeout,
                    )
                except TypeError:
                    hash_rows = await raw_conn.fetch(
                        "SELECT pk_hash, pk_values, row_hash FROM _mdb_rep.row_hashes WHERE table_name = $1",
                        table.name,
                    )
            hashes: dict[bytes, tuple[Any, bytes]] = {}
            for r in hash_rows:
                raw_pk_val = r["pk_values"]
                if isinstance(raw_pk_val, str):
                    raw_pk_val = json.loads(raw_pk_val)
                hashes[bytes(r["pk_hash"])] = (raw_pk_val, bytes(r["row_hash"]))
            return state_row, hashes

        state_row, stored_hashes = await self._run_sink_step_with_retry(
            table.name,
            "read_state",
            _read_remote_state,
            stop_check=stop_check,
        )
        prev_max_pk = state_row[0] if state_row else None
        prev_reconcile_pk = state_row[1] if state_row else None
        prev_row_count = int(state_row[2]) if (state_row and state_row[2] is not None) else None
        prev_status = state_row[3] if state_row else None

        # 2. Pure ODBC read & in-memory diff (no PostgreSQL transaction or connection held)
        seen_pk_hashes: set[bytes] = set()
        to_insert: list[tuple[bytes, Any, tuple[Any, ...], bytes]] = []
        to_update: list[tuple[bytes, Any, tuple[Any, ...], bytes]] = []
        total_rows = 0
        max_pk_val: Any = None
        has_max_pk = False

        async for batch in self._iter_mdb_batches(
            mdb_conn,
            f"SELECT {mdb_col_refs} FROM {mdb_table_ref}",
            columns=table.columns,
        ):
            for row in batch:
                pk_val = row[pk_idx]
                pk_hash = compute_pk_hash((pk_val,))
                row_hash = compute_row_hash(row)
                seen_pk_hashes.add(pk_hash)
                total_rows += 1
                if not has_max_pk or _pk_sort_key(pk_val) > _pk_sort_key(max_pk_val):
                    max_pk_val = pk_val
                    has_max_pk = True

                existing = stored_hashes.get(pk_hash)
                if existing is None:
                    to_insert.append((pk_hash, pk_val, row, row_hash))
                elif existing[1] != row_hash:
                    to_update.append((pk_hash, pk_val, row, row_hash))

        new_max_pk = str(max_pk_val) if has_max_pk and max_pk_val is not None else prev_max_pk
        new_reconcile_pk: Any = None
        deleted_pk_hashes = [h for h in stored_hashes.keys() if h not in seen_pk_hashes]

        if (
            not deleted_pk_hashes
            and not to_update
            and not to_insert
            and prev_status == "SUCCESS"
            and prev_row_count == total_rows
            and prev_max_pk == new_max_pk
            and prev_reconcile_pk is None
        ):
            duration_ms = (time.monotonic() - t0) * 1000.0
            return TableSyncResult(
                table=table.name,
                inserted=0,
                updated=0,
                deleted=0,
                total_rows=total_rows,
                duration_ms=round(duration_ms, 2),
            )

        q_table = f"public.{quote_ident(table.name)}"
        q_pk = quote_ident(pk_name)
        deleted_pk_vals = [
            bytes.fromhex(stored_hashes[h][0])
            if pk_col_schema.pg_type == "BYTEA" and isinstance(stored_hashes[h][0], str)
            else stored_hashes[h][0]
            for h in deleted_pk_hashes
        ]

        # 3. Short atomic per-table sink commit (rolls back ONLY this table on drop)
        async def _commit_diff() -> TableSyncResult:
            async with self._active_engine().begin() as pg_conn:
                await pg_conn.execute(
                    text(f"SET LOCAL statement_timeout = '{settings.DB_SINK_STATEMENT_TIMEOUT_MS}'")
                )
                await pg_conn.execute(
                    text(f"SET LOCAL lock_timeout = '{settings.DB_LOCK_TIMEOUT_MS}'")
                )
                raw_conn = await self._get_raw_asyncpg_conn(pg_conn)

                if deleted_pk_hashes:
                    for i in range(0, len(deleted_pk_vals), self.batch_size):
                        chunk_vals = deleted_pk_vals[i : i + self.batch_size]
                        chunk_hashes = deleted_pk_hashes[i : i + self.batch_size]
                        await raw_conn.execute(
                            f"DELETE FROM {q_table} WHERE {q_pk} = ANY($1)",
                            chunk_vals,
                        )
                        await raw_conn.execute(
                            "DELETE FROM _mdb_rep.row_hashes WHERE table_name = $1 AND pk_hash = ANY($2)",
                            table.name,
                            chunk_hashes,
                        )

                if to_update:
                    non_pk_cols = [c for c in table.columns if c.name != pk_name]
                    if non_pk_cols:
                        set_clause = ", ".join(
                            f"{quote_ident(c.name)} = ${i + 1}" for i, c in enumerate(non_pk_cols)
                        )
                        pk_param_idx = len(non_pk_cols) + 1
                        non_pk_indices = [i for i, c in enumerate(table.columns) if c.name != pk_name]
                        update_sql = f"UPDATE {q_table} SET {set_clause} WHERE {q_pk} = ${pk_param_idx}"
                        for i in range(0, len(to_update), self.batch_size):
                            chunk = to_update[i : i + self.batch_size]
                            update_params = [
                                tuple(row[idx] for idx in non_pk_indices) + (pk_val,)
                                for _, pk_val, row, _ in chunk
                            ]
                            await raw_conn.executemany(update_sql, update_params)

                    for i in range(0, len(to_update), self.batch_size):
                        chunk = to_update[i : i + self.batch_size]
                        await raw_conn.executemany(
                            "UPDATE _mdb_rep.row_hashes SET row_hash = $1 WHERE table_name = $2 AND pk_hash = $3",
                            [(row_hash, table.name, pk_hash) for pk_hash, _, _, row_hash in chunk],
                        )

                if to_insert:
                    col_names = [c.name for c in table.columns]
                    await self._copy_records_chunked(
                        raw_conn,
                        table.name,
                        [row for _, _, row, _ in to_insert],
                        col_names,
                        schema_name="public",
                        stop_check=stop_check,
                    )
                    upsert_hash_sql = """
                        INSERT INTO _mdb_rep.row_hashes (table_name, pk_hash, pk_values, row_hash)
                        VALUES ($1, $2, $3::jsonb, $4)
                        ON CONFLICT (table_name, pk_hash)
                        DO UPDATE SET pk_values = EXCLUDED.pk_values, row_hash = EXCLUDED.row_hash
                    """
                    for i in range(0, len(to_insert), self.batch_size):
                        chunk = to_insert[i : i + self.batch_size]
                        await raw_conn.executemany(
                            upsert_hash_sql,
                            [
                                (table.name, pk_hash, json.dumps(_json_safe_pk(pk_val)), row_hash)
                                for pk_hash, pk_val, _, row_hash in chunk
                            ],
                        )

                duration_ms = (time.monotonic() - t0) * 1000.0
                await pg_conn.execute(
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

        return await self._run_sink_step_with_retry(
            table.name,
            "commit_diff",
            _commit_diff,
            stop_check=stop_check,
        )

    async def _replicate_keyless_or_composite_table(
        self,
        mdb_conn: Any,
        table: TableSchema,
        is_mdbtools: bool,
        stop_check: Callable[[], bool] | None = None,
    ) -> TableSyncResult:
        t0 = time.monotonic()
        mdb_table_ref = format_mdb_ident(table.name, is_mdbtools)
        mdb_col_refs = ", ".join(format_mdb_ident(c.name, is_mdbtools) for c in table.columns)

        # 1. Pure ODBC read & hash (zero PG connection/transaction held)
        rows = await self._fetch_mdb_rows(
            mdb_conn,
            f"SELECT {mdb_col_refs} FROM {mdb_table_ref}",
            columns=table.columns,
        )
        row_hashes = [compute_row_hash(r) for r in rows]
        table_hash = compute_multiset_hash(row_hashes)
        total_rows = len(rows)

        async def _read_prev_state() -> Any:
            async with self._active_engine().connect() as pg_conn:
                return (
                    await pg_conn.execute(
                        text(
                            """
                            SELECT table_hash, row_count, status
                            FROM _mdb_rep.table_state
                            WHERE table_name = :t
                            """
                        ),
                        {"t": table.name},
                    )
                ).fetchone()

        prev_state = await self._run_sink_step_with_retry(
            table.name,
            "read_state",
            _read_prev_state,
            stop_check=stop_check,
        )

        if (
            prev_state is not None
            and prev_state[0] is not None
            and bytes(prev_state[0]) == table_hash
            and int(prev_state[1]) == total_rows
            and prev_state[2] == "SUCCESS"
        ):
            duration_ms = (time.monotonic() - t0) * 1000.0
            return TableSyncResult(
                table=table.name,
                inserted=0,
                updated=0,
                deleted=0,
                total_rows=total_rows,
                duration_ms=round(duration_ms, 2),
            )

        q_table = f"public.{quote_ident(table.name)}"
        col_names = [c.name for c in table.columns]
        bare_cols = ", ".join(quote_ident(c.name) for c in table.columns)
        s_cols = ", ".join(f"s.{quote_ident(c.name)}" for c in table.columns)
        row_hash_expr = f"md5(ROW({bare_cols})::text)::uuid"

        # 2. Short atomic per-table sink commit (rolls back ONLY this table on drop)
        async def _commit_multiset() -> TableSyncResult:
            async with self._active_engine().begin() as pg_conn:
                await pg_conn.execute(
                    text(f"SET LOCAL statement_timeout = '{settings.DB_SINK_STATEMENT_TIMEOUT_MS}'")
                )
                await pg_conn.execute(
                    text(f"SET LOCAL lock_timeout = '{settings.DB_LOCK_TIMEOUT_MS}'")
                )
                raw_conn = await self._get_raw_asyncpg_conn(pg_conn)

                target_has_rows = (
                    await pg_conn.execute(text(f"SELECT EXISTS (SELECT 1 FROM {q_table} LIMIT 1)"))
                ).scalar()

                if not target_has_rows:
                    deleted_count = 0
                    if rows:
                        await self._copy_records_chunked(
                            raw_conn,
                            table.name,
                            rows,
                            col_names,
                            schema_name="public",
                            stop_check=stop_check,
                        )
                    inserted_count = total_rows
                else:
                    await self._exec_with_timeout(
                        raw_conn,
                        f"CREATE TEMP TABLE _tmp_mirror (LIKE {q_table}) ON COMMIT DROP",
                    )

                    if rows:
                        await self._copy_records_chunked(
                            raw_conn,
                            "_tmp_mirror",
                            rows,
                            col_names,
                            stop_check=stop_check,
                        )

                    # Build compact (tid, 16-byte uuid hash, dup ordinal) temp tables ONCE.
                    # Partitioning by a single fixed-width UUID avoids multi-column disk sorts
                    # across wide rows and eliminates duplicate double-CTE scans for DELETE/INSERT.
                    await self._exec_with_timeout(
                        raw_conn,
                        f"""
                        CREATE TEMP TABLE _tmp_t ON COMMIT DROP AS
                        SELECT ctid AS _ctid,
                               _h,
                               ROW_NUMBER() OVER (PARTITION BY _h ORDER BY ctid)::integer AS _rn
                        FROM (
                            SELECT ctid, {row_hash_expr} AS _h
                            FROM {q_table}
                        ) t
                        """,
                    )
                    await self._exec_with_timeout(
                        raw_conn,
                        f"""
                        CREATE TEMP TABLE _tmp_s ON COMMIT DROP AS
                        SELECT ctid AS _ctid,
                               _h,
                               ROW_NUMBER() OVER (PARTITION BY _h ORDER BY ctid)::integer AS _rn
                        FROM (
                            SELECT ctid, {row_hash_expr} AS _h
                            FROM _tmp_mirror
                        ) s
                        """,
                    )
                    await self._exec_with_timeout(raw_conn, "ANALYZE _tmp_t")
                    await self._exec_with_timeout(raw_conn, "ANALYZE _tmp_s")

                    del_status = await self._exec_with_timeout(
                        raw_conn,
                        f"""
                        DELETE FROM {q_table} tgt
                        USING (
                            SELECT t._ctid
                            FROM _tmp_t t
                            LEFT JOIN _tmp_s s
                              ON t._h = s._h
                             AND t._rn = s._rn
                            WHERE s._ctid IS NULL
                        ) d
                        WHERE tgt.ctid = d._ctid
                        """,
                    )
                    deleted_count = _parse_asyncpg_rowcount(del_status)

                    ins_status = await self._exec_with_timeout(
                        raw_conn,
                        f"""
                        INSERT INTO {q_table} ({bare_cols})
                        SELECT {s_cols}
                        FROM _tmp_s sm
                        LEFT JOIN _tmp_t t
                          ON sm._h = t._h
                         AND sm._rn = t._rn
                        JOIN _tmp_mirror s
                          ON s.ctid = sm._ctid
                        WHERE t._ctid IS NULL
                        """,
                    )
                    inserted_count = _parse_asyncpg_rowcount(ins_status)

                duration_ms = (time.monotonic() - t0) * 1000.0
                await pg_conn.execute(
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

        return await self._run_sink_step_with_retry(
            table.name,
            "commit_multiset",
            _commit_multiset,
            stop_check=stop_check,
        )

    async def replicate_table(
        self,
        mdb_conn: Any,
        table: TableSchema,
        is_mdbtools: bool,
        stop_check: Callable[[], bool] | None = None,
    ) -> TableSyncResult:
        """Replicates a single table with decoupled ODBC reads and an atomic PG sink commit."""
        if len(table.pk_columns) == 1:
            result = await self._replicate_single_pk_table(
                mdb_conn, table, is_mdbtools, stop_check=stop_check
            )
        else:
            result = await self._replicate_keyless_or_composite_table(
                mdb_conn, table, is_mdbtools, stop_check=stop_check
            )

        if result.inserted:
            REPLICATOR_ROWS_CHANGED_TOTAL.labels(table=table.name, operation="insert").inc(result.inserted)
        if result.updated:
            REPLICATOR_ROWS_CHANGED_TOTAL.labels(table=table.name, operation="update").inc(result.updated)
        if result.deleted:
            REPLICATOR_ROWS_CHANGED_TOTAL.labels(table=table.name, operation="delete").inc(result.deleted)

        return result

    async def replicate_all(
        self,
        mdb_conn: Any,
        catalog: list[TableSchema],
        is_mdbtools: bool = False,
        stop_check: Callable[[], bool] | None = None,
        on_table_committed: Callable[[TableSchema, TableSyncResult], None] | None = None,
        preempt_check: Callable[[], bool] | None = None,
        skip_table_check: Callable[[TableSchema], bool] | None = None,
        on_table_timeout: Callable[[TableSchema, Exception], None] | None = None,
    ) -> list[TableSyncResult]:
        """Sequentially replicates every table in catalog, committing each table atomically."""
        cycle_start = time.monotonic()
        results: list[TableSyncResult] = []
        heavy_set = settings.heavy_table_names

        for table in catalog:
            if stop_check and stop_check():
                logger.warning("Stop requested mid-cycle; halting remaining tables")
                break
            if skip_table_check and skip_table_check(table):
                logger.info(
                    "Skipping table currently in timeout backoff cooldown",
                    table=table.name,
                )
                continue
            if (
                preempt_check
                and table.name.casefold() in heavy_set
                and preempt_check()
            ):
                logger.info(
                    "Deferring remaining heavy table so pending hot updates are not starved",
                    table=table.name,
                )
                break
            try:
                res = await self.replicate_table(
                    mdb_conn, table, is_mdbtools=is_mdbtools, stop_check=stop_check
                )
            except Exception as exc:
                if on_table_timeout is not None and is_timeout_error(exc):
                    on_table_timeout(table, exc)
                    continue
                raise
            results.append(res)
            if on_table_committed is not None:
                on_table_committed(table, res)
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
