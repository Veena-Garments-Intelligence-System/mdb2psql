import asyncio
import random
import threading
import time

import asyncpg
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from src.mdb_sync.config import settings
from src.mdb_sync.logging_config import get_logger

logger = get_logger(__name__)

_CONNECT_ASYNCPG_ERROR_TYPES = tuple(
    t
    for t in (
        getattr(asyncpg, "ConnectionDoesNotExistError", None),
        getattr(asyncpg, "PostgresConnectionError", None),
        getattr(asyncpg, "CannotConnectNowError", None),
        getattr(asyncpg, "ConnectionFailureError", None),
    )
    if t is not None
)
_CONNECT_ERROR_TYPES: tuple[type[BaseException], ...] = (
    TimeoutError,
    OSError,
    *_CONNECT_ASYNCPG_ERROR_TYPES,
)


class SinkConnectionError(Exception):
    """Raised when opening a TCP/PostgreSQL connection fails before executing SQL."""

    def __init__(
        self,
        message: str,
        *,
        host: str = "unknown",
        port: int | None = None,
        error_type: str = "ConnectionError",
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.host = host
        self.port = port
        self.error_type = error_type
        self.cause = cause


def _root_connect_error(exc: BaseException) -> BaseException | None:
    """Finds the underlying TCP/connection-stage exception in a SQLAlchemy/asyncpg chain."""
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(cur, _CONNECT_ERROR_TYPES):
            return cur
        orig = getattr(cur, "orig", None)
        if isinstance(orig, BaseException):
            cur = orig
            continue
        cur = cur.__cause__
    return None


def is_connect_stage_error(exc: BaseException) -> bool:
    """Returns True when exc is a TCP/socket/asyncpg connection-stage failure."""
    return isinstance(exc, SinkConnectionError) or _root_connect_error(exc) is not None


def get_engine_endpoint(eng: AsyncEngine | None = None) -> tuple[str, int | None]:
    """Extracts (host, port) from an AsyncEngine or falls back to configured URL."""
    target = eng
    if target is not None:
        url = getattr(target, "url", None)
        if url is not None:
            host = getattr(url, "host", None) or "unknown"
            port = getattr(url, "port", None)
            return str(host), int(port) if port is not None else None
    url = settings.postgres_sqlalchemy_url
    return str(url.host or "unknown"), int(url.port) if url.port is not None else None


def wrap_connect_error(exc: BaseException, eng: AsyncEngine | None = None) -> SinkConnectionError | None:
    """Wraps a connect-stage exception into SinkConnectionError with endpoint metadata."""
    if isinstance(exc, SinkConnectionError):
        return exc
    root = _root_connect_error(exc)
    if root is None:
        return None
    host, port = get_engine_endpoint(eng)
    error_type = type(root).__name__
    detail = str(root).strip().splitlines()[0] if str(root).strip() else ""
    endpoint = f"{host}:{port}" if port is not None else host
    msg = f"Failed to connect to PostgreSQL at {endpoint} ({error_type}: {detail})" if detail else f"Failed to connect to PostgreSQL at {endpoint} ({error_type})"
    wrapped = SinkConnectionError(
        msg,
        host=host,
        port=port,
        error_type=error_type,
        cause=root,
    )
    wrapped.__cause__ = root
    return wrapped


def _build_engine() -> AsyncEngine:
    return create_async_engine(
        settings.postgres_sqlalchemy_url,
        pool_size=settings.DB_POOL_SIZE,
        max_overflow=settings.DB_MAX_OVERFLOW,
        pool_recycle=settings.DB_POOL_RECYCLE,
        pool_timeout=settings.DB_POOL_TIMEOUT,
        pool_pre_ping=True,
        connect_args={
            "timeout": float(settings.DB_CONNECT_TIMEOUT),
            "command_timeout": float(settings.DB_COMMAND_TIMEOUT_SECONDS),
            "server_settings": {
                "application_name": "mdb2psql",
                "statement_timeout": str(settings.DB_STATEMENT_TIMEOUT_MS),
                "lock_timeout": str(settings.DB_LOCK_TIMEOUT_MS),
            },
        },
    )


engine: AsyncEngine = _build_engine()
AsyncSessionLocal = async_sessionmaker(
    autocommit=False,
    autoflush=False,
    expire_on_commit=False,
    bind=engine,
    class_=AsyncSession,
)
recreate_lock = threading.Lock()


def get_engine() -> AsyncEngine:
    """Returns the currently active SQLAlchemy AsyncEngine instance."""
    return engine


async def dispose_engine() -> None:
    """Disposes the active SQLAlchemy async connection pool safely."""
    with recreate_lock:
        active_engine = engine
    await active_engine.dispose()


async def recreate_db_engine() -> AsyncEngine:
    """Disposes and recreates the PostgreSQL async engine cleanly."""
    global engine
    with recreate_lock:
        logger.info("recreating_database_engine")
        old_engine = engine
        new_engine = _build_engine()
        engine = new_engine
        AsyncSessionLocal.configure(bind=new_engine)

    try:
        await old_engine.dispose()
    except Exception as e:
        logger.warning("failed_to_dispose_engine", error=str(e))

    logger.info("database_engine_recreated")
    return new_engine


async def verify_connection(timeout: float | None = None) -> None:
    """Runs a quick bounded SELECT 1 health query against the active async pool."""
    probe_timeout = float(timeout if timeout is not None else settings.DB_CONNECT_TIMEOUT)
    active_engine = get_engine()
    connected = False

    async def _probe() -> None:
        nonlocal connected
        try:
            async with active_engine.connect() as conn:
                connected = True
                await conn.execute(select(1))
        except Exception as exc:
            if not connected:
                wrapped = wrap_connect_error(exc, active_engine)
                if wrapped is not None:
                    raise wrapped from exc
            raise

    try:
        await asyncio.wait_for(_probe(), timeout=probe_timeout)
    except TimeoutError as exc:
        if not connected:
            wrapped = wrap_connect_error(exc, active_engine)
            if wrapped is not None:
                raise wrapped from exc
        raise


async def reset_pool_and_verify(timeout: float | None = None) -> AsyncEngine:
    """Disposes/recreates the async pool once and probes connectivity with SELECT 1."""
    new_engine = await recreate_db_engine()
    await verify_connection(timeout=timeout)
    return new_engine


async def init_db() -> None:
    """Verifies async PostgreSQL connectivity with bounded exponential backoff."""
    retry_count = 0
    start_time = time.time()

    retry_limit = settings.DB_STARTUP_RETRY_LIMIT
    backoff_min = settings.DB_STARTUP_MIN_BACKOFF
    backoff_max = settings.DB_STARTUP_MAX_BACKOFF
    backoff_factor = settings.DB_STARTUP_BACKOFF_FACTOR

    url = settings.postgres_sqlalchemy_url
    host = url.host or "unknown"
    database = url.database or "unknown"

    logger.info("Starting async database connection verification", host=host, database=database)

    while True:
        try:
            async with get_engine().connect() as conn:
                await conn.execute(select(1))
            logger.info("PostgreSQL async connection established", host=host, database=database)
            return
        except Exception as e:
            retry_count += 1
            elapsed = time.time() - start_time
            backoff = min(backoff_max, backoff_min * (backoff_factor ** max(0, retry_count - 1)))
            sleep_time = backoff + random.uniform(0, 0.25 * backoff)

            log_fn = logger.warning if retry_count < 10 else logger.error
            log_fn(
                "postgres_connection_failed",
                host=host,
                database=database,
                attempt=retry_count,
                exception_type=type(e).__name__,
                error_message=str(e).split("\n")[0],
                retry_in_seconds=round(sleep_time, 1),
            )

            if retry_limit is not None and retry_count >= retry_limit:
                logger.critical(
                    "Database startup connection retry limit reached",
                    retry_limit=retry_limit,
                    elapsed_seconds=round(elapsed, 1),
                )
                raise

            await asyncio.sleep(sleep_time)
