import asyncio
import codecs
from collections.abc import Buffer
from datetime import date, datetime, timedelta, timezone
import math
import os
import random
import re
import struct
import threading
import time
from typing import Any, Callable

import pyodbc
from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer

from src.mdb_sync.config import settings
from src.mdb_sync.core.fencing import FencingViolationError, NodeFencingManager
from src.mdb_sync.core.introspector import TableSchema, ensure_pg_schema, introspect_mdb
from src.mdb_sync.core.replicator import (
    CheckpointStore,
    PureMirrorReplicator,
    TableSyncResult,
)
from src.mdb_sync.core.snapshot import SnapshotManager
from src.mdb_sync.infrastructure.postgres.database import (
    SinkConnectionError,
    get_engine,
    recreate_db_engine,
    verify_connection,
)
from src.mdb_sync.logging_config import get_logger
from src.mdb_sync.utils.circuit_breaker import postgres_breaker
from src.mdb_sync.utils.errors import (
    DeduplicatedErrorLogger,
    ErrorKind,
    classify_error,
    is_schema_drift_error,
    should_reset_pool_on_error,
    summarize_error,
)
from src.mdb_sync.utils.health import scheduler_state
from src.mdb_sync.utils.metrics import REPLICATOR_LAST_SYNC_LAG_SECONDS

logger = get_logger(__name__)


_MDB_WCHAR_CODEC = "mdb_utf16_le_replace"
_MDB_WCHAR_32_CODEC = "mdb_utf32_le_replace"
_MDB_CHAR_CODEC = "mdb_char_replace"
_CODEC_LOCK = threading.Lock()
_CODECS_REGISTERED = False


def _strip_at_nul(decoded: str) -> str:
    nul_idx = decoded.find("\x00")
    return decoded[:nul_idx] if nul_idx != -1 else decoded


def _decode_utf16_le_tolerant(
    input_bytes: Buffer,
    errors: str = "strict",
    /,
) -> tuple[str, int]:
    raw = bytes(input_bytes)
    # Windows Access ODBC catalog calls (SQLTables/SQLColumns) can return narrow
    # single-byte ASCII bytes inside SQL_WCHAR/SQL_WMETADATA buffers when a custom
    # SQL_WCHAR codec is active. Detect un-widened ASCII before UTF-16-LE decoding.
    first_chunk = raw.split(b"\x00", 1)[0]
    if (len(first_chunk) >= 2 or (len(raw) == 1 and len(first_chunk) == 1)) and all(
        b in (0x09, 0x0A, 0x0D) or 0x20 <= b <= 0x7E for b in first_chunk
    ):
        return first_chunk.decode("ascii"), len(raw)
    decoded, _ = codecs.utf_16_le_decode(raw, "replace", True)
    return _strip_at_nul(decoded), len(raw)


def _decode_utf32_le_tolerant(
    input_bytes: Buffer,
    errors: str = "strict",
    /,
) -> tuple[str, int]:
    raw = bytes(input_bytes)
    decoded, _ = codecs.utf_32_le_decode(raw, "replace", True)
    return _strip_at_nul(decoded), len(raw)


def _decode_char_tolerant(
    input_bytes: Buffer,
    errors: str = "strict",
    /,
) -> tuple[str, int]:
    raw = bytes(input_bytes)
    try:
        decoded = raw.decode("utf-8", "strict")
    except UnicodeDecodeError:
        decoded = raw.decode("cp1252", "replace")
    return _strip_at_nul(decoded), len(raw)


def _mdb_codec_search(name: str) -> codecs.CodecInfo | None:
    norm = name.replace("-", "_").lower()
    if norm == _MDB_WCHAR_CODEC:
        return codecs.CodecInfo(
            name=_MDB_WCHAR_CODEC,
            encode=codecs.utf_16_le_encode,
            decode=_decode_utf16_le_tolerant,
        )
    if norm == _MDB_WCHAR_32_CODEC:
        return codecs.CodecInfo(
            name=_MDB_WCHAR_32_CODEC,
            encode=codecs.utf_32_le_encode,
            decode=_decode_utf32_le_tolerant,
        )
    if norm == _MDB_CHAR_CODEC:
        return codecs.CodecInfo(
            name=_MDB_CHAR_CODEC,
            encode=codecs.utf_8_encode,
            decode=_decode_char_tolerant,
        )
    return None


def register_mdb_codecs() -> None:
    """Registers tolerant pyodbc decoding codecs for Access ODBC metadata and text columns."""
    global _CODECS_REGISTERED
    if _CODECS_REGISTERED:
        return
    with _CODEC_LOCK:
        if _CODECS_REGISTERED:
            return
        codecs.register(_mdb_codec_search)
        _CODECS_REGISTERED = True


_OLE_AUTOMATION_EPOCH = datetime(1899, 12, 30)
_UNRECOGNIZED_TS_LENGTHS: set[int] = set()
_TEXT_TS_FORMATS = (
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d",
    "%m/%d/%Y %H:%M:%S",
    "%m/%d/%y %H:%M:%S",
    "%d/%m/%Y %H:%M:%S",
)


def _parse_text_timestamp(text_val: str) -> datetime | None:
    cleaned = text_val.replace("\x00", "").strip()
    if not cleaned:
        return None
    normalized = re.sub(r"\.(\d{6})\d+", r".\1", cleaned)
    try:
        return datetime.fromisoformat(normalized)
    except ValueError:
        pass
    for fmt in _TEXT_TS_FORMATS:
        try:
            return datetime.strptime(normalized, fmt)
        except ValueError:
            continue
    return None


def _safe_odbc_timestamp_converter(raw_bytes: bytes | bytearray | memoryview | str | datetime | date | None) -> datetime | None:
    """Safely decodes ODBC TIMESTAMP_STRUCT, DATE_STRUCT, Access 8-byte OLE Date, or text timestamps."""
    if raw_bytes is None:
        return None
    if isinstance(raw_bytes, datetime):
        return raw_bytes
    if isinstance(raw_bytes, date):
        return datetime(raw_bytes.year, raw_bytes.month, raw_bytes.day)
    if isinstance(raw_bytes, str):
        return _parse_text_timestamp(raw_bytes)

    raw = bytes(raw_bytes)
    if not raw:
        return None

    if len(raw) == 16:
        year, month, day, hour, minute, second, frac = struct.unpack("<hHHHHHI", raw)
        if year <= 0 or month == 0 or day == 0:
            return None
        try:
            return datetime(year, month, day, hour, minute, second, min(999999, frac // 1000))
        except ValueError:
            return None

    if len(raw) == 6:
        year, month, day = struct.unpack("<hHH", raw)
        if year <= 0 or month == 0 or day == 0:
            return None
        try:
            return datetime(year, month, day)
        except ValueError:
            return None

    if len(raw) == 8:
        (oa_days,) = struct.unpack("<d", raw)
        if math.isnan(oa_days) or math.isinf(oa_days) or oa_days < -657434.0 or oa_days > 2958465.999999:
            return None
        try:
            whole_days = math.trunc(oa_days)
            frac_days = abs(oa_days - whole_days)
            return _OLE_AUTOMATION_EPOCH + timedelta(days=whole_days) + timedelta(days=frac_days)
        except (OverflowError, ValueError):
            return None

    # Fallback for text-encoded ODBC date/time buffers (e.g. Date/Time Extended or MDBTools)
    try:
        decoded_text = raw.decode("utf-8", errors="ignore")
    except Exception:
        decoded_text = ""
    parsed_text = _parse_text_timestamp(decoded_text)
    if parsed_text is not None:
        return parsed_text

    if len(raw) not in _UNRECOGNIZED_TS_LENGTHS:
        _UNRECOGNIZED_TS_LENGTHS.add(len(raw))
        logger.warning(
            "Unrecognized ODBC timestamp byte payload; returning None",
            byte_len=len(raw),
            sample_hex=raw[:32].hex(),
        )
    return None


def default_open_mdb_readonly(mdb_path: str, mdb_driver: str | None = None) -> Any:
    driver = mdb_driver or settings.MDB_DRIVER
    dbq_path = os.path.normpath(mdb_path)
    if "MDBTools" in driver:
        conn_str = f"DRIVER={driver};DBQ={dbq_path};"
    else:
        conn_str = f"DRIVER={driver};DBQ={dbq_path};ReadOnly=1;"
    conn = pyodbc.connect(conn_str, readonly=True)
    if "MDBTools" in driver:
        conn.setdecoding(pyodbc.SQL_CHAR, encoding="utf-8")
        conn.setdecoding(pyodbc.SQL_WCHAR, encoding="utf-8")
        conn.setencoding(encoding="utf-8")
    else:
        register_mdb_codecs()
        wchar_codec = (
            _MDB_WCHAR_32_CODEC if getattr(pyodbc, "SQLWCHAR_SIZE", 2) == 4 else _MDB_WCHAR_CODEC
        )
        conn.setdecoding(pyodbc.SQL_CHAR, encoding=_MDB_CHAR_CODEC, ctype=pyodbc.SQL_CHAR)
        conn.setdecoding(pyodbc.SQL_WCHAR, encoding=wchar_codec, ctype=pyodbc.SQL_WCHAR)
        conn.setdecoding(pyodbc.SQL_WMETADATA, encoding=wchar_codec, ctype=pyodbc.SQL_WCHAR)
    conn.add_output_converter(pyodbc.SQL_TYPE_TIMESTAMP, _safe_odbc_timestamp_converter)
    conn.add_output_converter(pyodbc.SQL_TYPE_DATE, _safe_odbc_timestamp_converter)
    for legacy_attr in ("SQL_TIMESTAMP", "SQL_DATE"):
        legacy_code = getattr(pyodbc, legacy_attr, None)
        if legacy_code is not None and legacy_code not in (pyodbc.SQL_TYPE_TIMESTAMP, pyodbc.SQL_TYPE_DATE):
            conn.add_output_converter(legacy_code, _safe_odbc_timestamp_converter)
    return conn


class _MDBFileEventHandler(FileSystemEventHandler):
    def __init__(self, target_path: str, on_change: Callable[[], None]):
        super().__init__()
        self._target_path = os.path.abspath(target_path)
        self._on_change = on_change

    def _matches(self, path: str | bytes | None) -> bool:
        if not path:
            return False
        s_path = os.fsdecode(path)
        return os.path.abspath(s_path) == self._target_path

    def on_modified(self, event: FileSystemEvent) -> None:
        if not event.is_directory and self._matches(event.src_path):
            self._on_change()

    def on_created(self, event: FileSystemEvent) -> None:
        if not event.is_directory and self._matches(event.src_path):
            self._on_change()

    def on_moved(self, event: FileSystemEvent) -> None:
        dest = getattr(event, "dest_path", None)
        if not event.is_directory and (self._matches(event.src_path) or self._matches(dest)):
            self._on_change()


def _is_torn_mdb_odbc_error(exc: pyodbc.Error) -> bool:
    msg = str(exc)
    return "-1206" in msg or "Cannot open database" in msg


class SyncScheduler:
    """Event-driven near real-time MDB-to-PostgreSQL replication scheduler."""

    def __init__(
        self,
        fencing_manager: NodeFencingManager | None = None,
        mdb_path: str | None = None,
        mdb_driver: str | None = None,
        mdb_conn_factory: Callable[[str], Any] | None = None,
        debounce_ms: int | None = None,
        max_poll_seconds: float | None = None,
        force_reconcile_seconds: float | None = None,
        use_snapshot_copy: bool | None = None,
        failure_backoff_base_seconds: float | None = None,
        failure_backoff_max_seconds: float | None = None,
        snapshot_dir: str | None = None,
        snapshot_mode: str | None = None,
        snapshot_retry_attempts: int | None = None,
        snapshot_retry_delay_seconds: float | None = None,
        batch_size: int | None = None,
        reconcile_tail_window: int | None = None,
        checkpoint_path: str | None = None,
        lock_contention_poll_seconds: float | None = None,
        heavy_table_interval_seconds: float | None = None,
        error_log_cooldown_seconds: float | None = None,
    ):
        self.mdb_path = mdb_path or settings.MDB_PATH
        self.mdb_driver = mdb_driver or settings.MDB_DRIVER
        self.mdb_conn_factory = mdb_conn_factory or (
            lambda p: default_open_mdb_readonly(p, self.mdb_driver)
        )
        self.fencing_manager = fencing_manager or NodeFencingManager(
            engine=get_engine(),
            identity_path=settings.NODE_IDENTITY_PATH,
            node_label=settings.resolved_node_label,
            lease_ttl_seconds=settings.LEASE_TTL_SECONDS,
        )
        self.debounce_seconds = (debounce_ms if debounce_ms is not None else settings.SYNC_DEBOUNCE_MS) / 1000.0
        self.max_poll_seconds = (
            max_poll_seconds if max_poll_seconds is not None else settings.MAX_POLL_INTERVAL_SECONDS
        )
        self.force_reconcile_seconds = (
            force_reconcile_seconds
            if force_reconcile_seconds is not None
            else settings.FORCE_RECONCILE_INTERVAL_SECONDS
        )
        self.use_snapshot_copy = (
            use_snapshot_copy
            if use_snapshot_copy is not None
            else settings.USE_SNAPSHOT_COPY
        )
        self.failure_backoff_base_seconds = (
            failure_backoff_base_seconds
            if failure_backoff_base_seconds is not None
            else settings.FAILURE_BACKOFF_BASE_SECONDS
        )
        self.failure_backoff_max_seconds = (
            failure_backoff_max_seconds
            if failure_backoff_max_seconds is not None
            else settings.FAILURE_BACKOFF_MAX_SECONDS
        )
        self.snapshot_dir = snapshot_dir if snapshot_dir is not None else settings.SNAPSHOT_DIR
        self.snapshot_mode = (
            snapshot_mode if snapshot_mode is not None else settings.SNAPSHOT_MODE
        )
        self.snapshot_retry_attempts = (
            snapshot_retry_attempts
            if snapshot_retry_attempts is not None
            else settings.SNAPSHOT_RETRY_ATTEMPTS
        )
        self.snapshot_retry_delay_seconds = (
            snapshot_retry_delay_seconds
            if snapshot_retry_delay_seconds is not None
            else settings.SNAPSHOT_RETRY_DELAY_SECONDS
        )
        self.batch_size = batch_size if batch_size is not None else settings.BATCH_SIZE
        self.reconcile_tail_window = (
            reconcile_tail_window
            if reconcile_tail_window is not None
            else settings.RECONCILE_TAIL_WINDOW
        )
        self.lock_contention_poll_seconds = (
            lock_contention_poll_seconds
            if lock_contention_poll_seconds is not None
            else settings.LOCK_CONTENTION_POLL_SECONDS
        )
        self.heavy_table_interval_seconds = (
            heavy_table_interval_seconds
            if heavy_table_interval_seconds is not None
            else settings.HEAVY_TABLE_INTERVAL_SECONDS
        )

        resolved_ckpt_path = checkpoint_path or settings.CHECKPOINT_PATH
        if not resolved_ckpt_path:
            ident_path = getattr(self.fencing_manager, "identity_path", None)
            if isinstance(ident_path, str) and ident_path.strip():
                resolved_ckpt_path = os.path.join(
                    os.path.dirname(os.path.expanduser(ident_path)),
                    "checkpoint.json",
                )
        self.checkpoint_path = resolved_ckpt_path
        self.checkpoint = CheckpointStore(self.checkpoint_path)

        cooldown = (
            error_log_cooldown_seconds
            if error_log_cooldown_seconds is not None
            else settings.ERROR_LOG_COOLDOWN_SECONDS
        )
        self._error_logger = DeduplicatedErrorLogger(cooldown)
        self._sink_unreachable_since: float | None = None
        self._sink_unreachable_failures: int = 0
        self._sink_unreachable_suppressed: int = 0
        self._sink_unreachable_heartbeat_every: int = 5

        self._stop_event = asyncio.Event()
        self._dirty_event = asyncio.Event()
        self._event_lock = threading.Lock()
        self._pool_reset_lock = asyncio.Lock()
        self._last_fs_event_at: float = 0.0
        self._last_synced_stat: tuple[int, int] | None = None
        self._last_sync_monotonic: float = 0.0
        self._last_heavy_sync_monotonic: float = 0.0
        self._heavy_pending: bool = False
        self._table_timeout_state: dict[str, tuple[int, float]] = {}
        raw_schema_stat = self.checkpoint.data.get("schema_verified_stat")
        if (
            isinstance(raw_schema_stat, list)
            and len(raw_schema_stat) == 2
            and all(isinstance(v, int) for v in raw_schema_stat)
        ):
            self._schema_verified_stat: tuple[int, int] | None = (raw_schema_stat[0], raw_schema_stat[1])
        else:
            self._schema_verified_stat = None
        self._schema_drift_flagged: bool = bool(self.checkpoint.data.get("in_progress", False))
        self._observer: Any = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def _set_dirty_on_loop(self) -> None:
        self._dirty_event.set()

    def _mark_dirty(self) -> None:
        with self._event_lock:
            self._last_fs_event_at = time.monotonic()
        if self._loop is not None and not self._loop.is_closed():
            try:
                self._loop.call_soon_threadsafe(self._set_dirty_on_loop)
                return
            except RuntimeError:
                pass
        self._dirty_event.set()

    def stop(self, signum=None, frame=None) -> None:
        logger.info("Shutdown signal received. Stopping replication scheduler...")
        if self._loop is not None and not self._loop.is_closed():
            try:
                self._loop.call_soon_threadsafe(self._stop_event.set)
                self._loop.call_soon_threadsafe(self._dirty_event.set)
            except RuntimeError:
                self._stop_event.set()
                self._dirty_event.set()
        else:
            self._stop_event.set()
            self._dirty_event.set()
        if self._observer is not None:
            try:
                self._observer.stop()
            except Exception:
                pass

    def _start_watcher(self) -> None:
        watch_dir = os.path.dirname(os.path.abspath(self.mdb_path))
        if not os.path.isdir(watch_dir):
            logger.warning("MDB watch directory missing; relying on fallback polling", watch_dir=watch_dir)
            return

        try:
            handler = _MDBFileEventHandler(self.mdb_path, self._mark_dirty)
            observer = Observer()
            observer.schedule(handler, watch_dir, recursive=False)
            observer.daemon = True
            observer.start()
            self._observer = observer
            logger.info(
                "Started filesystem watcher",
                watch_dir=watch_dir,
                debounce_ms=round(self.debounce_seconds * 1000),
                fallback_poll_sec=self.max_poll_seconds,
            )
        except Exception as exc:
            logger.warning("Failed to start watchdog observer; using fallback polling", error=str(exc))

    def _stop_watcher(self) -> None:
        if self._observer is not None:
            try:
                self._observer.stop()
                self._observer.join(timeout=5.0)
            except Exception:
                pass
            self._observer = None

    async def _wait_or_stop(self, timeout: float) -> bool:
        """Sleep up to timeout seconds, returning True immediately if stop_event is set."""
        if self._stop_event.is_set():
            return True
        if timeout <= 0:
            return self._stop_event.is_set()
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return self._stop_event.is_set()

    async def _wait_debounced(self) -> None:
        """Waits for either a debounced FS event or the fallback poll timeout."""
        if self._stop_event.is_set():
            self._dirty_event.clear()
            return

        dirty_task = asyncio.create_task(self._dirty_event.wait())
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            done, pending = await asyncio.wait(
                {dirty_task, stop_task},
                timeout=self.max_poll_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                p.cancel()
        finally:
            for t in (dirty_task, stop_task):
                if not t.done():
                    t.cancel()

        if self._stop_event.is_set() or not self._dirty_event.is_set():
            self._dirty_event.clear()
            return

        while not self._stop_event.is_set():
            with self._event_lock:
                elapsed = time.monotonic() - self._last_fs_event_at
            remaining = self.debounce_seconds - elapsed
            if remaining <= 0:
                break
            await self._wait_or_stop(remaining)

        self._dirty_event.clear()

    @staticmethod
    def _partition_and_order_catalog(catalog: list[TableSchema]) -> list[TableSchema]:
        hot_set = settings.hot_table_names
        heavy_set = settings.heavy_table_names

        def _tier(tbl: TableSchema) -> tuple[int, str]:
            cf = tbl.name.casefold()
            if cf in hot_set:
                return (0, cf)
            if cf in heavy_set:
                return (2, cf)
            return (1, cf)

        return sorted(catalog, key=_tier)

    async def _reset_sink_pool_and_probe(self) -> None:
        async with self._pool_reset_lock:
            await recreate_db_engine()
            self.fencing_manager.engine = get_engine()
            try:
                await verify_connection(timeout=settings.DB_CONNECT_TIMEOUT)
            except Exception as exc:
                self._error_logger.log_error(
                    logger,
                    key=f"probe:{type(exc).__name__}",
                    event="PostgreSQL SELECT 1 probe failed after pool reset",
                    level="warning",
                    exc=exc,
                )

    def _is_table_in_backoff(self, table_name: str, now_mono: float | None = None) -> bool:
        entry = self._table_timeout_state.get(table_name)
        if entry is None:
            return False
        _, retry_after = entry
        ts = time.monotonic() if now_mono is None else now_mono
        return ts < retry_after

    def _earliest_table_backoff_remaining(self, now_mono: float | None = None) -> float | None:
        if not self._table_timeout_state:
            return None
        ts = time.monotonic() if now_mono is None else now_mono
        remaining = [until - ts for _, until in self._table_timeout_state.values() if until > ts]
        return min(remaining) if remaining else None

    def _record_table_timeout(self, table_name: str, exc: Exception) -> float:
        prev_count, _ = self._table_timeout_state.get(table_name, (0, 0.0))
        new_count = prev_count + 1
        base = max(0.0, float(settings.TABLE_TIMEOUT_BACKOFF_BASE_SECONDS))
        cap = max(base, float(settings.TABLE_TIMEOUT_BACKOFF_MAX_SECONDS))
        delay = min(cap, base * (2 ** (new_count - 1))) if base > 0.0 else 0.0
        self._table_timeout_state[table_name] = (new_count, time.monotonic() + delay)
        self._error_logger.log_error(
            logger,
            key=f"table_backoff:{table_name}:{type(exc).__name__}",
            event="Table entered timeout backoff cooldown; continuing other tables",
            level="warning",
            exc=exc,
            exhausted=True,
            table=table_name,
            consecutive_timeouts=new_count,
            cooldown_seconds=round(delay, 2),
        )
        return delay

    def _clear_table_backoff(self, table_name: str) -> None:
        prev = self._table_timeout_state.pop(table_name, None)
        if prev is not None:
            logger.info(
                "Table recovered from timeout backoff cooldown",
                table=table_name,
                prior_timeouts=prev[0],
            )

    def _compute_sink_backoff(self, consecutive_failures: int) -> float:
        seq = settings.TABLE_RETRY_BACKOFFS or (2.0, 5.0, 10.0, 30.0)
        idx = min(max(0, consecutive_failures - 1), len(seq) - 1)
        base = float(seq[idx])
        if self.failure_backoff_base_seconds < 1.0:
            base = min(base, max(0.0, self.failure_backoff_base_seconds * (2 ** idx)))
        cap = max(base, float(seq[-1]))
        if self.failure_backoff_base_seconds < 1.0:
            cap = min(cap, max(base, self.failure_backoff_max_seconds))
        return float(min(cap, max(0.0, base * random.uniform(0.85, 1.15))))

    async def run_once(
        self,
        force: bool = False,
        *,
        include_heavy: bool | None = None,
    ) -> list[TableSyncResult]:
        """Executes a single fenced snapshot-and-replicate cycle if the .mdb file changed."""
        if not os.path.exists(self.mdb_path):
            logger.warning("MDB file does not exist; skipping cycle", path=self.mdb_path)
            return []

        changed, current_stat = SnapshotManager.has_changed(self.mdb_path, self._last_synced_stat)
        now_mono = time.monotonic()
        reconcile_due = (
            self.force_reconcile_seconds > 0
            and (now_mono - self._last_sync_monotonic) >= self.force_reconcile_seconds
        )
        heavy_due = (
            self._heavy_pending
            and (now_mono - self._last_heavy_sync_monotonic) >= self.heavy_table_interval_seconds
        )
        resuming_interrupted = bool(self.checkpoint.data.get("in_progress"))
        all_deferred_in_backoff = False
        if not force and not changed and self._table_timeout_state:
            ckpt_committed = self.checkpoint.data.get("committed_tables", {})
            active_backed_off = [
                t for t, (_, until) in self._table_timeout_state.items() if now_mono < until
            ]
            if active_backed_off and all(t not in ckpt_committed for t in active_backed_off):
                # Avoid re-opening MDB via ODBC every 10-20s while deferred tables are cooling down.
                all_deferred_in_backoff = True
                heavy_due = False
                if resuming_interrupted:
                    reconcile_due = False

        if (
            not force
            and not changed
            and not reconcile_due
            and not heavy_due
            and (not resuming_interrupted or all_deferred_in_backoff)
            and scheduler_state.last_cycle_status in ("SUCCESS", "DEGRADED")
        ):
            self.fencing_manager.engine = get_engine()
            await self.fencing_manager.renew_lease(self.mdb_path)
            scheduler_state.fencing_ok = True
            return []

        logger.info(
            "Starting MDB replication cycle",
            mdb_path=self.mdb_path,
            force=force,
            stat_changed=changed,
            reconcile_due=reconcile_due,
            resuming_interrupted=resuming_interrupted,
        )
        self.fencing_manager.engine = get_engine()
        await self.fencing_manager.verify_or_bootstrap(self.mdb_path)
        scheduler_state.fencing_ok = True

        is_mdbtools = "MDBTools" in self.mdb_driver
        results: list[TableSyncResult] = []
        attempts = max(1, self.snapshot_retry_attempts)
        preempted = False
        included_heavy = False

        for attempt in range(1, attempts + 1):
            entered_sync = False
            try:
                with SnapshotManager.create_snapshot(
                    self.mdb_path,
                    snapshot_dir=self.snapshot_dir,
                    mode=self.snapshot_mode if self.use_snapshot_copy else "direct",
                    retry_attempts=self.snapshot_retry_attempts,
                    retry_delay_seconds=self.snapshot_retry_delay_seconds,
                    use_snapshot_copy=self.use_snapshot_copy,
                ) as snap_path:
                    mdb_conn = self.mdb_conn_factory(snap_path)
                    try:
                        catalog = introspect_mdb(
                            mdb_conn,
                            mdb_path=snap_path,
                            is_mdbtools=is_mdbtools,
                        )
                        ordered_catalog = self._partition_and_order_catalog(catalog)
                        logger.info("MDB schema introspected", tables=len(ordered_catalog))
                        entered_sync = True
                        async with self.fencing_manager.cycle_guard(
                            self.mdb_path, catalog=ordered_catalog
                        ):
                            need_schema_check = (
                                self._schema_drift_flagged
                                or self._schema_verified_stat != current_stat
                            )
                            if need_schema_check:
                                async with get_engine().begin() as pg_conn:
                                    schema_res = await ensure_pg_schema(pg_conn, ordered_catalog)
                                self._schema_verified_stat = current_stat
                                self._schema_drift_flagged = False
                                self.checkpoint.mark_schema_verified(current_stat)
                                logger.info(
                                    "PostgreSQL schema verified",
                                    tables_created=schema_res["tables_created"],
                                    columns_added=schema_res["columns_added"],
                                )
                            else:
                                logger.debug(
                                    "Skipping PostgreSQL schema check (stat unchanged, no drift)",
                                    tables=len(ordered_catalog),
                                )

                            replicator = PureMirrorReplicator(
                                engine=get_engine(),
                                batch_size=self.batch_size,
                                reconcile_tail_window=self.reconcile_tail_window,
                                engine_getter=get_engine,
                                on_transient_sink_error=self._reset_sink_pool_and_probe,
                                error_logger=self._error_logger,
                            )

                            selected_catalog = list(ordered_catalog)
                            if resuming_interrupted:
                                table_states = await replicator.get_table_states()
                                committed_ckpt = self.checkpoint.data.get("committed_tables", {})
                                ckpt_stat = self.checkpoint.data.get("mdb_stat")
                                cur_stat_list = (
                                    list(current_stat) if current_stat is not None else None
                                )
                                hot_set = settings.hot_table_names
                                selected_catalog = [
                                    tbl
                                    for tbl in ordered_catalog
                                    if (
                                        tbl.name not in committed_ckpt
                                        or table_states.get(tbl.name, {}).get("status") != "SUCCESS"
                                        or (
                                            ckpt_stat != cur_stat_list
                                            and tbl.name.casefold() in hot_set
                                        )
                                    )
                                ]
                                logger.info(
                                    "Resuming interrupted cycle for uncommitted/drifted tables",
                                    last_committed=self.checkpoint.data.get("last_committed_table"),
                                    remaining_tables=len(selected_catalog),
                                    total_tables=len(ordered_catalog),
                                )

                            heavy_set = settings.heavy_table_names
                            should_include_heavy = (
                                include_heavy
                                if include_heavy is not None
                                else True
                            )
                            if (
                                not should_include_heavy
                                and not force
                                and not reconcile_due
                                and not heavy_due
                                and not resuming_interrupted
                            ):
                                has_heavy = any(
                                    t.name.casefold() in heavy_set for t in selected_catalog
                                )
                                selected_catalog = [
                                    t for t in selected_catalog if t.name.casefold() not in heavy_set
                                ]
                                if has_heavy:
                                    self._heavy_pending = True

                            included_heavy = any(
                                t.name.casefold() in heavy_set for t in selected_catalog
                            )
                            if (
                                not force
                                and not changed
                                and selected_catalog
                                and all(self._is_table_in_backoff(t.name) for t in selected_catalog)
                            ):
                                logger.debug(
                                    "All remaining selected tables are in timeout backoff cooldown; skipping cycle",
                                    tables=[t.name for t in selected_catalog],
                                )
                                return []
                            self.checkpoint.begin_cycle(current_stat)

                            timed_out_tables: list[str] = []
                            skipped_backoff_tables: list[str] = []

                            def _on_committed(tbl: TableSchema, res: TableSyncResult) -> None:
                                self._clear_table_backoff(tbl.name)
                                self.checkpoint.record_table_committed(
                                    tbl.name,
                                    row_count=res.total_rows,
                                    last_max_pk=None,
                                )

                            def _skip_backoff(tbl: TableSchema) -> bool:
                                if not force and self._is_table_in_backoff(tbl.name):
                                    skipped_backoff_tables.append(tbl.name)
                                    return True
                                return False

                            def _on_table_timeout(tbl: TableSchema, exc: Exception) -> None:
                                timed_out_tables.append(tbl.name)
                                self._record_table_timeout(tbl.name, exc)

                            try:
                                results = await replicator.replicate_all(
                                    mdb_conn=mdb_conn,
                                    catalog=selected_catalog,
                                    is_mdbtools=is_mdbtools,
                                    stop_check=self._stop_event.is_set,
                                    on_table_committed=_on_committed,
                                    preempt_check=self._dirty_event.is_set
                                    if included_heavy and not force
                                    else None,
                                    skip_table_check=_skip_backoff,
                                    on_table_timeout=_on_table_timeout,
                                )
                            except Exception as rep_exc:
                                if is_schema_drift_error(rep_exc):
                                    self._schema_drift_flagged = True
                                    self.checkpoint.invalidate_schema_cache()
                                raise

                            completed_names = {r.table for r in results}
                            if any(t.name not in completed_names for t in selected_catalog):
                                preempted = True
                    finally:
                        try:
                            mdb_conn.close()
                        except Exception:
                            pass
                break
            except pyodbc.Error as exc:
                if entered_sync or not _is_torn_mdb_odbc_error(exc) or attempt >= attempts:
                    raise
                logger.warning(
                    "MDB snapshot appeared torn during concurrent write; retrying",
                    attempt=attempt,
                    max_attempts=attempts,
                    error=str(exc),
                )
                if self.snapshot_retry_delay_seconds > 0 and await self._wait_or_stop(
                    self.snapshot_retry_delay_seconds
                ):
                    return []

        if preempted:
            self._heavy_pending = True
        elif included_heavy:
            self._last_heavy_sync_monotonic = time.monotonic()
            self._heavy_pending = False

        if not preempted and not self._stop_event.is_set():
            self.checkpoint.finish_cycle(current_stat)

        self._last_synced_stat = current_stat
        self._last_sync_monotonic = time.monotonic()
        now_utc = datetime.now(timezone.utc)
        deferred_tables = [
            t for t, (_, until) in self._table_timeout_state.items()
            if time.monotonic() < until
        ]
        scheduler_state.last_cycle_completed_at = now_utc
        scheduler_state.last_cycle_monotonic = time.monotonic()
        scheduler_state.fencing_ok = True
        scheduler_state.tables_synced = len(results)
        scheduler_state.consecutive_failures = 0
        scheduler_state.last_error = None
        if deferred_tables:
            scheduler_state.last_cycle_status = "DEGRADED"
            scheduler_state.degraded = True
            scheduler_state.degraded_reason = (
                f"Tables in timeout backoff: {', '.join(sorted(deferred_tables))}"
            )
        else:
            scheduler_state.last_cycle_status = "SUCCESS"
            scheduler_state.degraded = False
            scheduler_state.degraded_reason = None
        REPLICATOR_LAST_SYNC_LAG_SECONDS.set(0.0)
        logger.info(
            "MDB replication cycle completed",
            tables=len(results),
            inserted=sum(r.inserted for r in results),
            updated=sum(r.updated for r in results),
            deleted=sum(r.deleted for r in results),
        )
        return results

    def _compute_failure_backoff(self, consecutive_failures: int) -> float:
        base = max(0.0, self.failure_backoff_base_seconds)
        cap = max(base, self.failure_backoff_max_seconds)
        if consecutive_failures <= 0 or base <= 0.0:
            return 0.0
        return float(min(cap, base * (2 ** (consecutive_failures - 1))))

    async def start(self) -> None:
        logger.info(
            "Pure Mirror Replication Scheduler Started",
            mdb_path=self.mdb_path,
            use_snapshot_copy=self.use_snapshot_copy,
            snapshot_mode=self.snapshot_mode if self.use_snapshot_copy else "direct",
        )
        self._loop = asyncio.get_running_loop()
        scheduler_state.thread = threading.current_thread()
        scheduler_state.task = asyncio.current_task()
        scheduler_state.consecutive_failures = 0
        scheduler_state.last_error = None
        scheduler_state.degraded = False
        scheduler_state.degraded_reason = None
        self._start_watcher()

        try:
            first_run = True
            consecutive_failures = 0
            while not self._stop_event.is_set():
                try:
                    if not postgres_breaker.is_available():
                        scheduler_state.degraded = True
                        scheduler_state.degraded_reason = "PostgreSQL circuit breaker OPEN"
                        self._error_logger.log_error(
                            logger,
                            key="breaker_open",
                            event="PostgreSQL circuit breaker is OPEN; waiting",
                            level="warning",
                        )
                        await self._wait_or_stop(self.max_poll_seconds)
                        continue

                    heavy_ready = (
                        first_run
                        or self._last_heavy_sync_monotonic == 0.0
                        or (time.monotonic() - self._last_heavy_sync_monotonic)
                        >= self.heavy_table_interval_seconds
                    )
                    if first_run:
                        await self.run_once(force=True)
                    else:
                        await self.run_once(force=False, include_heavy=heavy_ready)
                    first_run = False
                    if self._sink_unreachable_since is not None:
                        outage_duration = round(time.monotonic() - self._sink_unreachable_since, 1)
                        outage_failures = self._sink_unreachable_failures
                        suppressed = self._sink_unreachable_suppressed
                        self._sink_unreachable_since = None
                        self._sink_unreachable_failures = 0
                        self._sink_unreachable_suppressed = 0
                        logger.info(
                            "PostgreSQL sink connectivity restored",
                            state="recovered",
                            outage_duration_seconds=outage_duration,
                            failure_count=outage_failures,
                            suppressed_repeats=suppressed,
                        )
                    if consecutive_failures > 0 or scheduler_state.degraded:
                        self._error_logger.clear_state(
                            logger,
                            recovery_event="MDB replication loop recovered",
                            prior_failures=consecutive_failures,
                        )
                    consecutive_failures = 0
                    scheduler_state.consecutive_failures = 0
                    scheduler_state.last_error = None
                    scheduler_state.degraded = False
                    scheduler_state.degraded_reason = None
                except FencingViolationError:
                    scheduler_state.fencing_ok = False
                    scheduler_state.last_cycle_status = "FENCING_VIOLATION"
                    raise
                except Exception as exc:
                    kind = classify_error(exc)
                    summary = summarize_error(exc)

                    if kind == ErrorKind.LOCK_CONTENTION:
                        # Advisory lock contention must not increment failures or escalate backoff
                        scheduler_state.last_error = summary
                        scheduler_state.last_cycle_status = "LEASE_CONFLICT"
                        scheduler_state.degraded = True
                        scheduler_state.degraded_reason = "Advisory lock held by another session"
                        self._error_logger.log_error(
                            logger,
                            key="lock_contention",
                            event="Advisory lock contention on _mdb_rep; polling without failure escalation",
                            level="warning",
                            exc=exc,
                            poll_seconds=self.lock_contention_poll_seconds,
                            consecutive_failures=consecutive_failures,
                        )
                        await self._wait_or_stop(self.lock_contention_poll_seconds)
                        continue

                    consecutive_failures += 1
                    scheduler_state.consecutive_failures = consecutive_failures
                    scheduler_state.last_error = summary

                    if isinstance(exc, SinkConnectionError):
                        now_mono = time.monotonic()
                        is_transition = self._sink_unreachable_since is None
                        if is_transition:
                            self._sink_unreachable_since = now_mono
                            self._sink_unreachable_failures = 0
                            self._sink_unreachable_suppressed = 0
                        self._sink_unreachable_failures += 1

                        backoff = self._compute_sink_backoff(consecutive_failures)
                        scheduler_state.last_cycle_status = "sink_unreachable"
                        scheduler_state.degraded = True
                        scheduler_state.degraded_reason = (
                            f"sink_unreachable: {exc.host}:{exc.port} ({exc.error_type})"
                        )
                        if is_transition:
                            logger.warning(
                                "PostgreSQL sink unreachable; entering backoff without pool reset",
                                state="sink_unreachable",
                                host=exc.host,
                                port=exc.port,
                                error_type=exc.error_type,
                                next_retry_seconds=round(backoff, 2),
                                consecutive_failures=consecutive_failures,
                            )
                        elif self._sink_unreachable_failures % self._sink_unreachable_heartbeat_every == 0:
                            outage_seconds = round(now_mono - self._sink_unreachable_since, 1)
                            logger.warning(
                                "PostgreSQL sink still unreachable",
                                state="sink_unreachable",
                                host=exc.host,
                                port=exc.port,
                                error_type=exc.error_type,
                                consecutive_failures=consecutive_failures,
                                outage_failures=self._sink_unreachable_failures,
                                suppressed_repeats=self._sink_unreachable_suppressed,
                                outage_duration_seconds=outage_seconds,
                                next_retry_seconds=round(backoff, 2),
                            )
                            self._sink_unreachable_suppressed = 0
                        else:
                            self._sink_unreachable_suppressed += 1

                        await self._wait_or_stop(backoff)
                        continue

                    if kind == ErrorKind.MDB_ODBC:
                        scheduler_state.last_cycle_status = "MDB_ERROR"
                        scheduler_state.degraded = True
                        scheduler_state.degraded_reason = summary
                        backoff = self._compute_failure_backoff(consecutive_failures)
                        self._error_logger.log_error(
                            logger,
                            key=f"mdb_odbc:{type(exc).__name__}",
                            event="MDB snapshot/ODBC operation failed; skipping Postgres pool reset",
                            level="error",
                            exc=exc,
                            consecutive_failures=consecutive_failures,
                            backoff_seconds=backoff,
                        )
                        await self._wait_or_stop(backoff)
                        continue

                    if kind == ErrorKind.TRANSIENT_SINK:
                        scheduler_state.last_cycle_status = "DEGRADED"
                        scheduler_state.degraded = True
                        scheduler_state.degraded_reason = summary
                        if is_schema_drift_error(exc):
                            self._schema_drift_flagged = True
                            self.checkpoint.invalidate_schema_cache()
                        backoff = self._compute_sink_backoff(consecutive_failures)
                        if should_reset_pool_on_error(exc):
                            self._error_logger.log_error(
                                logger,
                                key=f"sink_outage:{type(exc).__name__}",
                                event="PostgreSQL sink outage; resetting async pool and keeping health degraded",
                                level="error",
                                exc=exc,
                                consecutive_failures=consecutive_failures,
                                backoff_seconds=round(backoff, 2),
                            )
                            await self._reset_sink_pool_and_probe()
                        else:
                            self._error_logger.log_error(
                                logger,
                                key=f"sink_timeout:{type(exc).__name__}",
                                event="PostgreSQL command/query timeout; probing connection before pool reset",
                                level="warning",
                                exc=exc,
                                consecutive_failures=consecutive_failures,
                                backoff_seconds=round(backoff, 2),
                            )
                            try:
                                await verify_connection(timeout=settings.DB_CONNECT_TIMEOUT)
                            except Exception:
                                await self._reset_sink_pool_and_probe()
                        await self._wait_or_stop(backoff)
                        continue

                    scheduler_state.last_cycle_status = "FAILED"
                    scheduler_state.degraded = True
                    scheduler_state.degraded_reason = summary
                    backoff = self._compute_failure_backoff(consecutive_failures)
                    self._error_logger.log_error(
                        logger,
                        key=f"unexpected:{type(exc).__name__}",
                        event="Unexpected replication cycle error",
                        level="error",
                        exc=exc,
                        consecutive_failures=consecutive_failures,
                        backoff_seconds=backoff,
                    )
                    await self._wait_or_stop(backoff)
                    continue

                if self._stop_event.is_set():
                    break

                await self._wait_debounced()
        finally:
            self._stop_watcher()
