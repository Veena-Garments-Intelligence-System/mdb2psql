import os
import socket
from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL, make_url


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # PostgreSQL (supports discrete PG* env vars, or fallback to DATABASE_URL / POSTGRES_URI)
    PGHOST: str | None = Field(default=None, validation_alias="PGHOST")
    PGPORT: int = Field(default=5432, validation_alias="PGPORT")
    PGUSER: str | None = Field(default=None, validation_alias="PGUSER")
    PGPASSWORD: str | None = Field(default=None, validation_alias="PGPASSWORD")
    PGDATABASE: str | None = Field(default=None, validation_alias="PGDATABASE")
    PGSSLMODE: str | None = Field(default=None, validation_alias="PGSSLMODE")

    DATABASE_URL: str = Field(
        default="postgresql+asyncpg://postgres:postgres@localhost:5432/mdb_sync",
        validation_alias=AliasChoices("DATABASE_URL", "POSTGRES_URI"),
    )

    @staticmethod
    def _resolve_pg_host(host: str | None) -> str:
        resolved = (host or "localhost").strip()
        is_docker = os.path.exists("/.dockerenv") or os.environ.get("IS_DOCKER", "false").lower() == "true"
        if is_docker:
            if resolved in ("127.0.0.1", "localhost"):
                return os.environ.get("POSTGRES_HOST", "postgres")
            return resolved
        if resolved in ("vgis-postgres", "graphora-postgres", "postgres", "host.docker.internal"):
            return "localhost"
        return resolved

    def build_postgres_url(self, *, async_driver: bool = True) -> URL:
        """Build a SQLAlchemy URL from discrete PG* vars (preferred) or DATABASE_URL fallback."""
        has_pg_vars = any(
            val is not None and str(val).strip() != ""
            for val in (self.PGHOST, self.PGUSER, self.PGDATABASE)
        )
        username: str | None
        password: str | None
        if has_pg_vars:
            host = self._resolve_pg_host(self.PGHOST)
            port = int(self.PGPORT or 5432)
            username = self.PGUSER.strip() if self.PGUSER and self.PGUSER.strip() else "postgres"
            password = self.PGPASSWORD
            database = self.PGDATABASE.strip() if self.PGDATABASE and self.PGDATABASE.strip() else "mdb_sync"
            query: dict[str, str] = {}
        else:
            parsed = make_url(self.DATABASE_URL.strip())
            host = self._resolve_pg_host(parsed.host)
            port = int(parsed.port or 5432)
            username = parsed.username
            password = parsed.password
            database = parsed.database or "mdb_sync"
            query = {str(k): str(v) for k, v in parsed.query.items()}

        is_azure = host.lower().endswith(".postgres.database.azure.com")
        ssl_pref = self.PGSSLMODE.strip().lower() if self.PGSSLMODE and self.PGSSLMODE.strip() else None

        if async_driver:
            drivername = "postgresql+asyncpg"
            raw_sslmode = ssl_pref or query.pop("sslmode", None)
            if raw_sslmode is not None and "ssl" not in query:
                query["ssl"] = "disable" if raw_sslmode.lower() == "disable" else "require"
            elif is_azure and "ssl" not in query:
                query["ssl"] = "require"
        else:
            drivername = "postgresql+psycopg2"
            raw_ssl = query.pop("ssl", None)
            if ssl_pref is not None:
                query["sslmode"] = ssl_pref
            elif raw_ssl is not None and "sslmode" not in query:
                query["sslmode"] = "disable" if raw_ssl.lower() == "disable" else "require"
            elif is_azure and "sslmode" not in query:
                query["sslmode"] = "require"

        return URL.create(
            drivername=drivername,
            username=username,
            password=password,
            host=host,
            port=port,
            database=database,
            query=query,
        )

    @property
    def postgres_sqlalchemy_url(self) -> URL:
        return self.build_postgres_url(async_driver=True)

    @property
    def postgres_url(self) -> str:
        return self.postgres_sqlalchemy_url.render_as_string(hide_password=False)

    @property
    def sync_postgres_url(self) -> str:
        return self.build_postgres_url(async_driver=False).render_as_string(hide_password=False)

    # Source MDB
    MDB_PATH: str = "./data/raw/Billing.mdb"
    MDB_DRIVER: str = "{Microsoft Access Driver (*.mdb, *.accdb)}"
    USE_SNAPSHOT_COPY: bool = False
    SNAPSHOT_DIR: str | None = None
    SNAPSHOT_MODE: str = "direct"  # direct | auto | vss | copy
    SNAPSHOT_RETRY_ATTEMPTS: int = 3
    SNAPSHOT_RETRY_DELAY_SECONDS: float = 2.0

    def mdb_connection_string(self, mdb_path: str | None = None) -> str:
        path = os.path.normpath(mdb_path or self.MDB_PATH)
        if "MDBTools" in self.MDB_DRIVER:
            return f"DRIVER={self.MDB_DRIVER};DBQ={path};"
        return f"DRIVER={self.MDB_DRIVER};DBQ={path};ReadOnly=1;"

    # Cross-Node Fencing & Control Plane
    NODE_IDENTITY_PATH: str = "~/.mdb_rep/identity.json"
    NODE_LABEL: str = ""
    LEASE_TTL_SECONDS: int = 60
    INSTANCE_LOCK_PATH: str = "~/.mdb_rep/mdb_sync.lock"

    @property
    def resolved_node_label(self) -> str:
        return self.NODE_LABEL.strip() or socket.gethostname()

    # Near Real-Time Replication Loop
    SYNC_DEBOUNCE_MS: int = 500
    MAX_POLL_INTERVAL_SECONDS: float = 10.0
    FORCE_RECONCILE_INTERVAL_SECONDS: float = 60.0
    FAILURE_BACKOFF_BASE_SECONDS: float = 15.0
    FAILURE_BACKOFF_MAX_SECONDS: float = 300.0
    TABLE_RETRY_BACKOFFS: tuple[float, ...] = (2.0, 5.0, 10.0, 30.0)
    TABLE_TIMEOUT_RETRIES: int = 1
    TABLE_TIMEOUT_BACKOFF_BASE_SECONDS: float = 60.0
    TABLE_TIMEOUT_BACKOFF_MAX_SECONDS: float = 300.0
    LOCK_CONTENTION_POLL_SECONDS: float = 5.0
    ERROR_LOG_COOLDOWN_SECONDS: float = 60.0
    CHECKPOINT_PATH: str | None = None
    HOT_TABLES: str = "BILL_MASTER,Receipt_Master,CustomerLedger,ReturnGoods,DailyReport"
    HEAVY_TABLES: str = "Bill_Detail,LR_MASTER"
    HEAVY_TABLE_INTERVAL_SECONDS: float = 20.0
    RECONCILE_TAIL_WINDOW: int = 5000
    BATCH_SIZE: int = 1000
    COPY_BATCH_SIZE: int = 5000

    # DB Connection Pool & Timeout Hardening
    DB_POOL_SIZE: int = 5
    DB_MAX_OVERFLOW: int = 5
    DB_POOL_RECYCLE: int = 1800
    DB_POOL_TIMEOUT: int = 30
    DB_CONNECT_TIMEOUT: int = 10
    DB_COMMAND_TIMEOUT_SECONDS: float = 60.0
    DB_COPY_TIMEOUT_SECONDS: float = 120.0
    DB_STATEMENT_TIMEOUT_MS: int = 30000
    DB_SINK_STATEMENT_TIMEOUT_MS: int = 120000
    DB_LOCK_TIMEOUT_MS: int = 5000

    @property
    def hot_table_names(self) -> frozenset[str]:
        return frozenset(n.strip().casefold() for n in self.HOT_TABLES.split(",") if n.strip())

    @property
    def heavy_table_names(self) -> frozenset[str]:
        return frozenset(n.strip().casefold() for n in self.HEAVY_TABLES.split(",") if n.strip())

    # Startup Resilience
    DB_STARTUP_RETRY_LIMIT: int | None = None
    DB_STARTUP_MIN_BACKOFF: float = 5.0
    DB_STARTUP_MAX_BACKOFF: float = 60.0
    DB_STARTUP_BACKOFF_FACTOR: float = 1.5

    # Circuit Breaker
    CB_FAILURE_THRESHOLD: int = 5
    CB_RECOVERY_TIMEOUT: int = 30
    CB_SUCCESS_THRESHOLD: int = 2

    # Health / Metrics HTTP Server
    HEALTH_HOST: str = "0.0.0.0"
    HEALTH_PORT: int = 8000
    HEALTH_MAX_CONSECUTIVE_FAILURES: int = 3

    # Alerting
    SLACK_WEBHOOK_URL: str | None = None
    WEBHOOK_URL: str | None = None

    # Logging
    LOG_LEVEL: str = "info"
    LOG_FORMAT: str = "auto"
    LOG_MAX_BYTES: int = 10 * 1024 * 1024
    LOG_BACKUP_COUNT: int = 5


settings = Settings()
