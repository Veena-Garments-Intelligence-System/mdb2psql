from prometheus_client import Counter, Gauge, Histogram
from sqlalchemy.pool import QueuePool
from src.mdb_sync.infrastructure.postgres.database import get_engine

REPLICATOR_FENCING_OK = Gauge(
    "replicator_fencing_ok",
    "1 if cross-node fencing check passed, 0 otherwise",
)

REPLICATOR_TABLES_SYNCED = Gauge(
    "replicator_tables_synced",
    "Number of tables synchronized in the latest replication cycle",
)

REPLICATOR_ROWS_CHANGED_TOTAL = Counter(
    "replicator_rows_changed_total",
    "Total number of rows replicated into PostgreSQL public schema",
    ["table", "operation"],
)

REPLICATOR_LAST_SYNC_LAG_SECONDS = Gauge(
    "replicator_last_sync_lag_seconds",
    "Seconds elapsed since the latest MDB modification or successful sync cycle",
)

REPLICATION_CYCLE_DURATION = Histogram(
    "replicator_cycle_duration_seconds",
    "Duration of end-to-end MDB replication cycles in seconds",
)

POOL_SIZE = Gauge("connection_pool_size", "SQLAlchemy connection pool configured size")
POOL_CHECKED_OUT = Gauge("connection_pool_checked_out", "SQLAlchemy connection pool checked out connections")
POOL_CHECKED_IN = Gauge("connection_pool_checked_in", "SQLAlchemy connection pool checked in connections")
POOL_OVERFLOW = Gauge("connection_pool_overflow", "SQLAlchemy connection pool overflow connections")


def update_pool_metrics() -> None:
    """Updates SQLAlchemy connection pool usage gauges from the active engine."""
    try:
        pool = get_engine().pool
        if isinstance(pool, QueuePool):
            POOL_SIZE.set(pool.size())
            POOL_CHECKED_OUT.set(pool.checkedout())
            POOL_CHECKED_IN.set(pool.checkedin())
            POOL_OVERFLOW.set(pool.overflow())
    except Exception:
        pass
