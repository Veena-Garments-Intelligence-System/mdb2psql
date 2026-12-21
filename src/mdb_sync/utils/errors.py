from dataclasses import dataclass
from enum import Enum
import errno
import socket
import time
from typing import Any

import asyncpg
import pyodbc
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError, SQLAlchemyError

from src.mdb_sync.core.fencing import FencingViolationError, LeaseConflictError
from src.mdb_sync.core.snapshot import (
    InsufficientDiskSpaceError,
    SnapshotTornError,
    VSSUnavailableError,
)


class ErrorKind(str, Enum):
    FENCING_VIOLATION = "fencing_violation"
    LOCK_CONTENTION = "lock_contention"
    MDB_ODBC = "mdb_odbc"
    TRANSIENT_SINK = "transient_sink"
    UNEXPECTED = "unexpected"


_TRANSIENT_WINERRORS = frozenset({64, 121, 10053, 10054, 10060, 10061, 11001, 11002})
_TRANSIENT_ERRNOS = frozenset(
    errno_val
    for name in (
        "ECONNRESET",
        "ECONNABORTED",
        "ECONNREFUSED",
        "EPIPE",
        "ETIMEDOUT",
        "EHOSTUNREACH",
        "ENETUNREACH",
        "EAI_AGAIN",
    )
    if (errno_val := getattr(errno, name, None)) is not None
)
_TRANSIENT_SUBSTRINGS = (
    "winerror 64",
    "winerror 121",
    "connectiondoesnotexisterror",
    "connection does not exist",
    "getaddrinfo",
    "connection was closed",
    "connection reset",
    "broken pipe",
    "network name is no longer available",
    "semaphore timeout period has expired",
    "could not connect to server",
    "connection timed out",
    "operation timed out",
    "timeout expired",
    "server closed the connection unexpectedly",
    "terminating connection due to administrator command",
    "cannot connect now",
)
_TRANSIENT_ASYNCPG_TYPES = tuple(
    t
    for t in (
        getattr(asyncpg, "PostgresConnectionError", None),
        getattr(asyncpg, "ConnectionDoesNotExistError", None),
        getattr(asyncpg, "CannotConnectNowError", None),
        getattr(asyncpg, "TooManyConnectionsError", None),
        getattr(asyncpg, "InterfaceError", None),
        getattr(asyncpg, "QueryCanceledError", None),
        getattr(asyncpg, "ConnectionFailureError", None),
    )
    if t is not None
)


def _iter_exception_chain(exc: BaseException) -> list[BaseException]:
    seen: set[int] = set()
    chain: list[BaseException] = []
    stack: list[BaseException | None] = [exc]
    while stack:
        cur = stack.pop()
        if cur is None or id(cur) in seen:
            continue
        seen.add(id(cur))
        chain.append(cur)
        orig = getattr(cur, "orig", None)
        if isinstance(orig, BaseException):
            stack.append(orig)
        if cur.__cause__ is not None:
            stack.append(cur.__cause__)
        if cur.__context__ is not None:
            stack.append(cur.__context__)
    return chain


def summarize_error(exc: BaseException) -> str:
    """Returns a single-line concise description of an exception."""
    msg = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
    if msg:
        return f"{type(exc).__name__}: {msg}" if type(exc).__name__ not in msg else msg
    return type(exc).__name__


def classify_error(exc: BaseException) -> ErrorKind:
    """Classifies exceptions into fencing, lock contention, MDB/ODBC, transient sink, or unexpected."""
    chain = _iter_exception_chain(exc)

    for item in chain:
        if isinstance(item, FencingViolationError):
            return ErrorKind.FENCING_VIOLATION

    for item in chain:
        if isinstance(item, LeaseConflictError):
            return ErrorKind.LOCK_CONTENTION

    for item in chain:
        if isinstance(
            item,
            (
                pyodbc.Error,
                SnapshotTornError,
                VSSUnavailableError,
                InsufficientDiskSpaceError,
            ),
        ):
            return ErrorKind.MDB_ODBC

    for item in chain:
        if isinstance(item, _TRANSIENT_ASYNCPG_TYPES):
            return ErrorKind.TRANSIENT_SINK
        if isinstance(item, (OperationalError, InterfaceError, TimeoutError, socket.gaierror, ConnectionError)):
            return ErrorKind.TRANSIENT_SINK
        if isinstance(item, DBAPIError) and getattr(item, "connection_invalidated", False):
            return ErrorKind.TRANSIENT_SINK
        if isinstance(item, SQLAlchemyError):
            return ErrorKind.TRANSIENT_SINK
        if isinstance(item, OSError):
            winerr = getattr(item, "winerror", None)
            if winerr in _TRANSIENT_WINERRORS or item.errno in _TRANSIENT_ERRNOS:
                return ErrorKind.TRANSIENT_SINK
        msg_lower = str(item).lower()
        if any(marker in msg_lower for marker in _TRANSIENT_SUBSTRINGS):
            return ErrorKind.TRANSIENT_SINK

    return ErrorKind.UNEXPECTED


_CONNECTION_DROP_ASYNCPG_TYPES = tuple(
    t
    for t in (
        getattr(asyncpg, "PostgresConnectionError", None),
        getattr(asyncpg, "ConnectionDoesNotExistError", None),
        getattr(asyncpg, "CannotConnectNowError", None),
        getattr(asyncpg, "TooManyConnectionsError", None),
        getattr(asyncpg, "ConnectionFailureError", None),
    )
    if t is not None
)
_TIMEOUT_ASYNCPG_TYPES = tuple(
    t
    for t in (getattr(asyncpg, "QueryCanceledError", None),)
    if t is not None
)


def is_connection_drop_error(exc: BaseException) -> bool:
    """Returns True when the exception chain indicates a broken/dropped database connection."""
    for item in _iter_exception_chain(exc):
        if _CONNECTION_DROP_ASYNCPG_TYPES and isinstance(item, _CONNECTION_DROP_ASYNCPG_TYPES):
            return True
        if isinstance(item, (ConnectionError, socket.gaierror)):
            return True
        if isinstance(item, DBAPIError) and getattr(item, "connection_invalidated", False):
            return True
        if isinstance(item, OSError) and not isinstance(item, TimeoutError):
            winerr = getattr(item, "winerror", None)
            if winerr in _TRANSIENT_WINERRORS or item.errno in _TRANSIENT_ERRNOS:
                return True
        msg_lower = str(item).lower()
        if any(
            marker in msg_lower
            for marker in (
                "winerror 64",
                "winerror 121",
                "connectiondoesnotexisterror",
                "connection does not exist",
                "getaddrinfo",
                "connection was closed",
                "connection reset",
                "broken pipe",
                "network name is no longer available",
                "semaphore timeout period has expired",
                "could not connect to server",
                "server closed the connection unexpectedly",
                "terminating connection due to administrator command",
                "cannot connect now",
            )
        ):
            return True
    return False


def is_timeout_error(exc: BaseException) -> bool:
    """Returns True for query/command timeouts that are not underlying connection drops."""
    if is_connection_drop_error(exc):
        return False
    for item in _iter_exception_chain(exc):
        if isinstance(item, TimeoutError):
            return True
        if _TIMEOUT_ASYNCPG_TYPES and isinstance(item, _TIMEOUT_ASYNCPG_TYPES):
            return True
        pgcode = getattr(item, "pgcode", None) or getattr(item, "sqlstate", None)
        if pgcode == "57014":  # query_canceled / statement_timeout
            return True
    return False


def should_reset_pool_on_error(exc: BaseException) -> bool:
    """Returns True only when a sink error warrants tearing down the global connection pool."""
    if classify_error(exc) != ErrorKind.TRANSIENT_SINK:
        return False
    return not is_timeout_error(exc)


def is_schema_drift_error(exc: BaseException) -> bool:
    """Returns True when PostgreSQL reports a missing table/column indicating cached schema drifted."""
    undefined_types = tuple(
        t
        for t in (
            getattr(asyncpg, "UndefinedTableError", None),
            getattr(asyncpg, "UndefinedColumnError", None),
        )
        if t is not None
    )
    for item in _iter_exception_chain(exc):
        if undefined_types and isinstance(item, undefined_types):
            return True
        pgcode = getattr(item, "pgcode", None) or getattr(item, "sqlstate", None)
        if pgcode in ("42P01", "42703"):
            return True
    return False


@dataclass
class _ErrorBucket:
    suppressed_count: int = 0
    total_count: int = 0
    last_emitted_monotonic: float = 0.0
    last_summary: str = ""


class DeduplicatedErrorLogger:
    """Rate-limits repeated identical error logs and emits tracebacks only on transitions or exhaustion."""

    def __init__(self, cooldown_seconds: float = 60.0):
        self.cooldown_seconds = max(0.0, float(cooldown_seconds))
        self._buckets: dict[str, _ErrorBucket] = {}
        self._active_state: str | None = None

    def log_error(
        self,
        log: Any,
        *,
        key: str,
        event: str,
        level: str = "error",
        exc: BaseException | None = None,
        exhausted: bool = False,
        now: float | None = None,
        **fields: Any,
    ) -> bool:
        """Emits on state transition, retry exhaustion, or cooldown expiry; suppresses duplicates."""
        ts = time.monotonic() if now is None else now
        summary = summarize_error(exc) if exc is not None else str(fields.get("error", ""))
        bucket = self._buckets.get(key)
        is_transition = (self._active_state != key) or (bucket is None)

        if bucket is None:
            bucket = _ErrorBucket()
            self._buckets[key] = bucket

        bucket.total_count += 1
        bucket.last_summary = summary
        self._active_state = key

        cooldown_elapsed = (
            bucket.last_emitted_monotonic <= 0.0
            or (ts - bucket.last_emitted_monotonic) >= self.cooldown_seconds
        )
        should_emit = is_transition or exhausted or cooldown_elapsed
        if not should_emit:
            bucket.suppressed_count += 1
            return False

        suppressed = bucket.suppressed_count
        bucket.suppressed_count = 0
        bucket.last_emitted_monotonic = ts

        emit_fields = dict(fields)
        if summary and "error" not in emit_fields:
            emit_fields["error"] = summary
        if suppressed > 0:
            emit_fields["suppressed_repeats"] = suppressed
        if bucket.total_count > 1:
            emit_fields["occurrences"] = bucket.total_count
        if exc is not None and (is_transition or exhausted):
            emit_fields["exc_info"] = exc

        log_method = getattr(log, level, log.error)
        log_method(event, **emit_fields)
        return True

    def clear_state(
        self,
        log: Any | None = None,
        *,
        recovery_event: str | None = None,
        **fields: Any,
    ) -> int:
        """Clears active error tracking on recovery and optionally logs suppressed counts."""
        total_suppressed = sum(b.suppressed_count for b in self._buckets.values())
        prev_state = self._active_state
        self._buckets.clear()
        self._active_state = None
        if log is not None and recovery_event and prev_state is not None:
            log.info(
                recovery_event,
                previous_error_state=prev_state,
                suppressed_repeats=total_suppressed,
                **fields,
            )
        return total_suppressed
