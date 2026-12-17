import asyncio
import codecs
from collections.abc import Buffer
from datetime import date, datetime, timedelta, timezone
import math
import os
import re
import struct
import threading
import time
from typing import Any, Callable

import pyodbc
from sqlalchemy.exc import SQLAlchemyError
from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer

from src.mdb_sync.config import settings
from src.mdb_sync.core.fencing import (
    FencingViolationError,
    LeaseConflictError,
    NodeFencingManager,
)
from src.mdb_sync.core.introspector import ensure_pg_schema, introspect_mdb
from src.mdb_sync.core.replicator import PureMirrorReplicator, TableSyncResult
from src.mdb_sync.core.snapshot import (
    InsufficientDiskSpaceError,
    SnapshotManager,
    SnapshotTornError,
    VSSUnavailableError,
)
from src.mdb_sync.infrastructure.postgres.database import get_engine, recreate_db_engine
from src.mdb_sync.logging_config import get_logger
from src.mdb_sync.utils.circuit_breaker import postgres_breaker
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

        self._stop_event = asyncio.Event()
        self._dirty_event = asyncio.Event()
        self._event_lock = threading.Lock()
        self._last_fs_event_at: float = 0.0
        self._last_synced_stat: tuple[int, int] | None = None
        self._last_sync_monotonic: float = 0.0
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

    async def run_once(self, force: bool = False) -> list[TableSyncResult]:
        """Executes a single fenced snapshot-and-replicate cycle if the .mdb file changed."""
        if not os.path.exists(self.mdb_path):
            logger.warning("MDB file does not exist; skipping cycle", path=self.mdb_path)
            return []

        changed, current_stat = SnapshotManager.has_changed(self.mdb_path, self._last_synced_stat)
        reconcile_due = (
            self.force_reconcile_seconds > 0
            and (time.monotonic() - self._last_sync_monotonic) >= self.force_reconcile_seconds
        )
        if not force and not changed and not reconcile_due and scheduler_state.last_cycle_status == "SUCCESS":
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
        )
        self.fencing_manager.engine = get_engine()
        await self.fencing_manager.verify_or_bootstrap(self.mdb_path)
        scheduler_state.fencing_ok = True

        is_mdbtools = "MDBTools" in self.mdb_driver
        results: list[TableSyncResult] = []
        attempts = max(1, self.snapshot_retry_attempts)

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
                        logger.info("MDB schema introspected", tables=len(catalog))
                        entered_sync = True
                        async with self.fencing_manager.cycle_guard(self.mdb_path, catalog=catalog):
                            async with get_engine().begin() as pg_conn:
                                schema_res = await ensure_pg_schema(pg_conn, catalog)
                            logger.info(
                                "PostgreSQL schema verified",
                                tables_created=schema_res["tables_created"],
                                columns_added=schema_res["columns_added"],
                            )

                            replicator = PureMirrorReplicator(
                                engine=get_engine(),
                                batch_size=self.batch_size,
                                reconcile_tail_window=self.reconcile_tail_window,
                            )
                            results = await replicator.replicate_all(
                                mdb_conn=mdb_conn,
                                catalog=catalog,
                                is_mdbtools=is_mdbtools,
                                stop_check=self._stop_event.is_set,
                            )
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

        self._last_synced_stat = current_stat
        self._last_sync_monotonic = time.monotonic()
        now_utc = datetime.now(timezone.utc)
        scheduler_state.last_cycle_completed_at = now_utc
        scheduler_state.last_cycle_monotonic = time.monotonic()
        scheduler_state.last_cycle_status = "SUCCESS"
        scheduler_state.fencing_ok = True
        scheduler_state.tables_synced = len(results)
        scheduler_state.consecutive_failures = 0
        scheduler_state.last_error = None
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
        self._start_watcher()

        try:
            first_run = True
            consecutive_failures = 0
            while not self._stop_event.is_set():
                try:
                    if not postgres_breaker.is_available():
                        logger.warning("PostgreSQL circuit breaker is OPEN. Waiting...")
                        await self._wait_or_stop(self.max_poll_seconds)
                        continue

                    await self.run_once(force=first_run)
                    first_run = False
                    consecutive_failures = 0
                    scheduler_state.consecutive_failures = 0
                    scheduler_state.last_error = None
                except FencingViolationError:
                    scheduler_state.fencing_ok = False
                    scheduler_state.last_cycle_status = "FENCING_VIOLATION"
                    raise
                except LeaseConflictError as exc:
                    consecutive_failures += 1
                    scheduler_state.consecutive_failures = consecutive_failures
                    scheduler_state.last_error = str(exc).split("\n")[0]
                    scheduler_state.last_cycle_status = "LEASE_CONFLICT"
                    backoff = self._compute_failure_backoff(consecutive_failures)
                    logger.warning(
                        "Advisory lock held by another worker; backing off",
                        consecutive_failures=consecutive_failures,
                        backoff_seconds=backoff,
                        error=str(exc),
                    )
                    await self._wait_or_stop(backoff)
                    continue
                except (
                    pyodbc.Error,
                    SnapshotTornError,
                    VSSUnavailableError,
                    InsufficientDiskSpaceError,
                ) as exc:
                    consecutive_failures += 1
                    scheduler_state.consecutive_failures = consecutive_failures
                    scheduler_state.last_error = str(exc).split("\n")[0]
                    scheduler_state.last_cycle_status = "MDB_ERROR"
                    backoff = self._compute_failure_backoff(consecutive_failures)
                    logger.error(
                        "MDB snapshot/ODBC operation failed; skipping Postgres pool reset",
                        consecutive_failures=consecutive_failures,
                        backoff_seconds=backoff,
                        error=str(exc),
                        exc_info=True,
                    )
                    await self._wait_or_stop(backoff)
                    continue
                except SQLAlchemyError as exc:
                    consecutive_failures += 1
                    scheduler_state.consecutive_failures = consecutive_failures
                    scheduler_state.last_error = str(exc).split("\n")[0]
                    scheduler_state.last_cycle_status = "FAILED"
                    backoff = self._compute_failure_backoff(consecutive_failures)
                    logger.error(
                        "PostgreSQL replication error; resetting async connection pool",
                        consecutive_failures=consecutive_failures,
                        backoff_seconds=backoff,
                        error=str(exc).split("\n")[0],
                        exc_info=True,
                    )
                    await recreate_db_engine()
                    await self._wait_or_stop(backoff)
                    continue
                except Exception as exc:
                    consecutive_failures += 1
                    scheduler_state.consecutive_failures = consecutive_failures
                    scheduler_state.last_error = str(exc).split("\n")[0]
                    scheduler_state.last_cycle_status = "FAILED"
                    backoff = self._compute_failure_backoff(consecutive_failures)
                    logger.error(
                        "Unexpected replication cycle error",
                        consecutive_failures=consecutive_failures,
                        backoff_seconds=backoff,
                        error=str(exc).split("\n")[0],
                        exc_info=True,
                    )
                    await self._wait_or_stop(backoff)
                    continue

                if self._stop_event.is_set():
                    break

                await self._wait_debounced()
        finally:
            self._stop_watcher()
