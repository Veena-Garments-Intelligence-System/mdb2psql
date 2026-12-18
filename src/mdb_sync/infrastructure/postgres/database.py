import asyncio
import random
import threading
import time

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from src.mdb_sync.config import settings
from src.mdb_sync.logging_config import get_logger

logger = get_logger(__name__)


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

    async def _probe() -> None:
        async with get_engine().connect() as conn:
            await conn.execute(select(1))

    await asyncio.wait_for(_probe(), timeout=probe_timeout)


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
