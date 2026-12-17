import os
import socket
from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # PostgreSQL (supports both DATABASE_URL and legacy POSTGRES_URI)
    DATABASE_URL: str = Field(
        default="postgresql://postgres:postgres@localhost:5432/mdb_sync",
        validation_alias=AliasChoices("DATABASE_URL", "POSTGRES_URI"),
    )

    @property
    def postgres_url(self) -> str:
        is_docker = os.path.exists("/.dockerenv") or os.environ.get("IS_DOCKER", "false").lower() == "true"

        uri = self.DATABASE_URL
        if uri.startswith("postgresql+asyncpg://"):
            uri = uri.replace("postgresql+asyncpg://", "postgresql://", 1)

        if is_docker:
            docker_host = os.environ.get("POSTGRES_HOST", "postgres")
            uri = uri.replace("@127.0.0.1", f"@{docker_host}")
            uri = uri.replace("@localhost", f"@{docker_host}")
            return uri

        uri = uri.replace("@vgis-postgres", "@localhost")
        uri = uri.replace("@graphora-postgres", "@localhost")
        uri = uri.replace("@postgres", "@localhost")
        return uri.replace("@host.docker.internal", "@localhost")

    # Source MDB
    MDB_PATH: str = "./data/raw/Billing.mdb"
    MDB_DRIVER: str = "{Microsoft Access Driver (*.mdb, *.accdb)}"
    USE_SNAPSHOT_COPY: bool = False
    SNAPSHOT_DIR: str | None = None
    SNAPSHOT_MODE: str = "direct"  # direct | auto | vss | copy
    SNAPSHOT_RETRY_ATTEMPTS: int = 3
    SNAPSHOT_RETRY_DELAY_SECONDS: float = 2.0

    def mdb_connection_string(self, mdb_path: str | None = None) -> str:
        path = mdb_path or self.MDB_PATH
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
    RECONCILE_TAIL_WINDOW: int = 5000
    BATCH_SIZE: int = 1000

    # DB Connection Pool & Timeout Hardening
    DB_POOL_SIZE: int = 5
    DB_MAX_OVERFLOW: int = 5
    DB_POOL_RECYCLE: int = 1800
    DB_POOL_TIMEOUT: int = 30
    DB_CONNECT_TIMEOUT: int = 10
    DB_STATEMENT_TIMEOUT_MS: int = 30000
    DB_LOCK_TIMEOUT_MS: int = 5000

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
