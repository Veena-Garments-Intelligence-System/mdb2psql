import random
import threading
import time
from urllib.parse import urlparse
from sqlalchemy import create_engine, select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import sessionmaker
from src.mdb_sync.config import settings
from src.mdb_sync.logging_config import get_logger

logger = get_logger(__name__)


def _build_engine() -> Engine:
    pg_options = (
        f"-c statement_timeout={settings.DB_STATEMENT_TIMEOUT_MS} "
        f"-c lock_timeout={settings.DB_LOCK_TIMEOUT_MS}"
    )
    return create_engine(
        settings.postgres_url,
        pool_size=settings.DB_POOL_SIZE,
        max_overflow=settings.DB_MAX_OVERFLOW,
        pool_recycle=settings.DB_POOL_RECYCLE,
        pool_timeout=settings.DB_POOL_TIMEOUT,
        pool_pre_ping=True,
        connect_args={
            "connect_timeout": settings.DB_CONNECT_TIMEOUT,
            "options": pg_options,
        },
    )


engine: Engine = _build_engine()
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
recreate_lock = threading.Lock()


def get_engine() -> Engine:
    """Returns the currently active SQLAlchemy Engine instance."""
    return engine


def dispose_engine() -> None:
    """Disposes the active SQLAlchemy connection pool safely."""
    with recreate_lock:
        engine.dispose()


def recreate_db_engine() -> Engine:
    """Disposes and recreates the PostgreSQL engine cleanly under lock."""
    global engine
    with recreate_lock:
        logger.info("recreating_database_engine")
        try:
            engine.dispose()
        except Exception as e:
            logger.warning("failed_to_dispose_engine", error=str(e))

        engine = _build_engine()
        SessionLocal.configure(bind=engine)
        logger.info("database_engine_recreated")
        return engine


def init_db() -> None:
    """Verifies database connectivity with bounded exponential backoff."""
    retry_count = 0
    start_time = time.time()

    retry_limit = settings.DB_STARTUP_RETRY_LIMIT
    backoff_min = settings.DB_STARTUP_MIN_BACKOFF
    backoff_max = settings.DB_STARTUP_MAX_BACKOFF
    backoff_factor = settings.DB_STARTUP_BACKOFF_FACTOR

    parsed = urlparse(settings.postgres_url)
    host = parsed.hostname or "unknown"
    database = parsed.path.lstrip("/") or "unknown"

    logger.info("Starting database connection verification", host=host, database=database)

    while True:
        try:
            with get_engine().connect() as conn:
                conn.execute(select(1))
            logger.info("PostgreSQL connection established", host=host, database=database)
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

            time.sleep(sleep_time)
