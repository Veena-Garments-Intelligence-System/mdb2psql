from contextlib import asynccontextmanager
from dataclasses import dataclass
import hashlib
import json
import os
import tempfile
import uuid
from typing import Any, AsyncIterator

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from src.mdb_sync.infrastructure.postgres.database import wrap_connect_error
from src.mdb_sync.logging_config import get_logger
from src.mdb_sync.utils.metrics import REPLICATOR_FENCING_OK

logger = get_logger(__name__)

EX_CONFIG = 78
FENCING_ADVISORY_LOCK_ID = 5571288121042152018


class FencingViolationError(Exception):
    """Raised when target PostgreSQL DB is bound to a different node_id."""


class LeaseConflictError(Exception):
    """Raised when another active process holds the PostgreSQL fencing advisory lock."""


@dataclass(frozen=True)
class NodeIdentity:
    node_id: str
    node_label: str
    mdb_fingerprint: str


def compute_mdb_fingerprint(mdb_path: str, catalog: list[Any] | None = None) -> str:
    """Computes a SHA-256 fingerprint from the sorted MDB catalog and file creation metadata."""
    abs_path = os.path.abspath(mdb_path)
    ctime_ns = ""
    try:
        st = os.stat(abs_path)
        ctime_ns = str(getattr(st, "st_birthtime_ns", st.st_ctime_ns))
    except OSError:
        pass

    catalog_summary: list[dict[str, Any]] = []
    if catalog:
        for tbl in sorted(catalog, key=lambda t: t.name):
            catalog_summary.append(
                {
                    "table": tbl.name,
                    "pk": list(tbl.pk_columns),
                    "columns": [
                        [c.name, c.access_type, c.pg_type]
                        for c in sorted(tbl.columns, key=lambda c: c.ordinal_position)
                    ],
                }
            )

    payload = json.dumps(
        {
            "mdb_path": os.path.basename(abs_path),
            "ctime_ns": ctime_ns,
            "catalog": catalog_summary,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _atomic_write_json(path: str, data: dict[str, Any]) -> None:
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".identity_", suffix=".tmp", dir=parent or ".")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def load_or_create_local_identity(
    identity_path: str,
    node_label: str,
    mdb_fingerprint: str,
) -> NodeIdentity:
    """Loads persistent local node identity or atomically creates a new UUID4 identity."""
    resolved = os.path.expanduser(identity_path)
    if os.path.exists(resolved):
        with open(resolved, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        node_id = str(raw["node_id"])
        stored_label = str(raw.get("node_label") or node_label)
        stored_fp = str(raw.get("mdb_fingerprint") or mdb_fingerprint)
        if mdb_fingerprint and mdb_fingerprint != stored_fp:
            _atomic_write_json(
                resolved,
                {
                    "node_id": node_id,
                    "node_label": node_label or stored_label,
                    "mdb_fingerprint": mdb_fingerprint,
                },
            )
            stored_fp = mdb_fingerprint
        return NodeIdentity(
            node_id=node_id,
            node_label=node_label or stored_label,
            mdb_fingerprint=stored_fp,
        )

    identity = NodeIdentity(
        node_id=str(uuid.uuid4()),
        node_label=node_label,
        mdb_fingerprint=mdb_fingerprint,
    )
    _atomic_write_json(
        resolved,
        {
            "node_id": identity.node_id,
            "node_label": identity.node_label,
            "mdb_fingerprint": identity.mdb_fingerprint,
        },
    )
    logger.info(
        "Created local node identity",
        path=resolved,
        node_id=identity.node_id,
        node_label=identity.node_label,
    )
    return identity


class NodeFencingManager:
    """Enforces cross-node fencing and control-plane bootstrap in schema _mdb_rep."""

    def __init__(
        self,
        engine: AsyncEngine,
        identity_path: str,
        node_label: str,
        lease_ttl_seconds: int = 60,
    ):
        self.engine = engine
        self.identity_path = identity_path
        self.node_label = node_label
        self.lease_ttl_seconds = lease_ttl_seconds

    async def _bootstrap_control_plane_ddl(self, conn: AsyncConnection, identity: NodeIdentity) -> None:
        await conn.execute(text("CREATE SCHEMA IF NOT EXISTS _mdb_rep"))
        await conn.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS _mdb_rep.node_identity (
                    singleton_id INT PRIMARY KEY DEFAULT 1 CHECK (singleton_id = 1),
                    node_id TEXT NOT NULL,
                    node_label TEXT NOT NULL,
                    mdb_fingerprint TEXT NOT NULL,
                    lease_expires_at TIMESTAMPTZ NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        )
        await conn.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS _mdb_rep.table_state (
                    table_name TEXT PRIMARY KEY,
                    has_pk BOOLEAN NOT NULL,
                    pk_columns JSONB NOT NULL,
                    last_max_pk TEXT,
                    last_reconcile_pk TEXT,
                    table_hash BYTEA,
                    row_count BIGINT NOT NULL DEFAULT 0,
                    last_synced_at TIMESTAMPTZ,
                    last_duration_ms DOUBLE PRECISION,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    last_error TEXT
                )
                """
            )
        )
        await conn.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS _mdb_rep.row_hashes (
                    table_name TEXT NOT NULL,
                    pk_hash BYTEA NOT NULL,
                    pk_values JSONB NOT NULL,
                    row_hash BYTEA NOT NULL,
                    PRIMARY KEY (table_name, pk_hash)
                )
                """
            )
        )
        await conn.execute(
            text(
                """
                INSERT INTO _mdb_rep.node_identity (
                    singleton_id, node_id, node_label, mdb_fingerprint, lease_expires_at
                )
                VALUES (
                    1,
                    :node_id,
                    :node_label,
                    :mdb_fingerprint,
                    NOW() + make_interval(secs => CAST(:ttl AS double precision))
                )
                ON CONFLICT (singleton_id) DO NOTHING
                """
            ),
            {
                "node_id": identity.node_id,
                "node_label": identity.node_label,
                "mdb_fingerprint": identity.mdb_fingerprint,
                "ttl": self.lease_ttl_seconds,
            },
        )

    async def _verify_or_bootstrap_on_conn(self, conn: AsyncConnection, identity: NodeIdentity) -> None:
        exists = (
            await conn.execute(
                text(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM information_schema.tables
                        WHERE table_schema = '_mdb_rep'
                          AND table_name = 'node_identity'
                    )
                    """
                )
            )
        ).scalar()

        if exists:
            row = (
                await conn.execute(
                    text(
                        """
                        SELECT node_id, node_label, lease_expires_at
                        FROM _mdb_rep.node_identity
                        WHERE singleton_id = 1
                        """
                    )
                )
            ).fetchone()

            if row is not None:
                db_node_id = row[0]
                if db_node_id != identity.node_id:
                    REPLICATOR_FENCING_OK.set(0)
                    logger.critical(
                        "Cross-node fencing violation: Postgres DB is bound to another node",
                        db_node_id=db_node_id,
                        db_node_label=row[1],
                        local_node_id=identity.node_id,
                        local_node_label=identity.node_label,
                    )
                    raise FencingViolationError(
                        f"Database bound to node_id={db_node_id}, refusing local node_id={identity.node_id}"
                    )

                await conn.execute(
                    text(
                        """
                        UPDATE _mdb_rep.node_identity
                        SET node_label = :node_label,
                            mdb_fingerprint = :mdb_fingerprint,
                            lease_expires_at = NOW() + make_interval(secs => CAST(:ttl AS double precision)),
                            updated_at = NOW()
                        WHERE singleton_id = 1
                        """
                    ),
                    {
                        "node_label": identity.node_label,
                        "mdb_fingerprint": identity.mdb_fingerprint,
                        "ttl": self.lease_ttl_seconds,
                    },
                )
                await conn.commit()
                REPLICATOR_FENCING_OK.set(1)
                return

        await self._bootstrap_control_plane_ddl(conn, identity)
        await conn.commit()
        REPLICATOR_FENCING_OK.set(1)

    @asynccontextmanager
    async def _open_connection(self) -> AsyncIterator[AsyncConnection]:
        """Opens a connection and wraps connect-stage failures as SinkConnectionError."""
        conn_ctx = self.engine.connect()
        try:
            conn = await conn_ctx.__aenter__()
        except Exception as exc:
            wrapped = wrap_connect_error(exc, self.engine)
            if wrapped is not None:
                raise wrapped from exc
            raise
        try:
            yield conn
        except BaseException as exc:
            await conn_ctx.__aexit__(type(exc), exc, exc.__traceback__)
            raise
        else:
            await conn_ctx.__aexit__(None, None, None)

    async def verify_or_bootstrap(self, mdb_path: str, catalog: list[Any] | None = None) -> NodeIdentity:
        """Verifies node fencing under pg_try_advisory_lock or bootstraps _mdb_rep on an empty DB."""
        fingerprint = compute_mdb_fingerprint(mdb_path, catalog)
        identity = load_or_create_local_identity(self.identity_path, self.node_label, fingerprint)

        async with self._open_connection() as conn:
            acquired = (
                await conn.execute(
                    text("SELECT pg_try_advisory_lock(:lock_id)"),
                    {"lock_id": FENCING_ADVISORY_LOCK_ID},
                )
            ).scalar()
            if not acquired:
                raise LeaseConflictError("Failed to acquire _mdb_rep advisory lock")
            try:
                await self._verify_or_bootstrap_on_conn(conn, identity)
            finally:
                try:
                    await conn.rollback()
                    await conn.execute(
                        text("SELECT pg_advisory_unlock(:lock_id)"),
                        {"lock_id": FENCING_ADVISORY_LOCK_ID},
                    )
                    await conn.commit()
                except Exception:
                    pass
        return identity

    @asynccontextmanager
    async def cycle_guard(self, mdb_path: str, catalog: list[Any] | None = None) -> AsyncIterator[NodeIdentity]:
        """Holds the PostgreSQL advisory lock across an entire replication cycle and renews lease."""
        fingerprint = compute_mdb_fingerprint(mdb_path, catalog)
        identity = load_or_create_local_identity(self.identity_path, self.node_label, fingerprint)

        async with self._open_connection() as guard_conn:
            acquired = (
                await guard_conn.execute(
                    text("SELECT pg_try_advisory_lock(:lock_id)"),
                    {"lock_id": FENCING_ADVISORY_LOCK_ID},
                )
            ).scalar()
            if not acquired:
                raise LeaseConflictError("Another replicator instance holds the advisory lock")

            try:
                await self._verify_or_bootstrap_on_conn(guard_conn, identity)
                yield identity
                try:
                    await self._renew_lease_on_conn(guard_conn, identity)
                except FencingViolationError:
                    raise
                except Exception as exc:
                    logger.warning(
                        "Fencing guard connection lost during cycle; renewing lease on fresh connection",
                        error=str(exc).split("\n")[0],
                    )
                    try:
                        await self.renew_lease(mdb_path)
                    except FencingViolationError:
                        raise
                    except Exception as renew_exc:
                        logger.warning(
                            "Deferred fencing lease renewal failed; will retry next cycle",
                            error=str(renew_exc).split("\n")[0],
                        )
            finally:
                try:
                    await guard_conn.rollback()
                    await guard_conn.execute(
                        text("SELECT pg_advisory_unlock(:lock_id)"),
                        {"lock_id": FENCING_ADVISORY_LOCK_ID},
                    )
                    await guard_conn.commit()
                except Exception:
                    pass

    async def _renew_lease_on_conn(self, conn: AsyncConnection, identity: NodeIdentity) -> None:
        row = (
            await conn.execute(
                text("SELECT node_id FROM _mdb_rep.node_identity WHERE singleton_id = 1")
            )
        ).fetchone()
        if row is None or row[0] != identity.node_id:
            REPLICATOR_FENCING_OK.set(0)
            raise FencingViolationError("Node identity ownership lost or modified during cycle")

        await conn.execute(
            text(
                """
                UPDATE _mdb_rep.node_identity
                SET lease_expires_at = NOW() + make_interval(secs => CAST(:ttl AS double precision)),
                    updated_at = NOW()
                WHERE singleton_id = 1
                """
            ),
            {"ttl": self.lease_ttl_seconds},
        )
        await conn.commit()
        REPLICATOR_FENCING_OK.set(1)

    async def renew_lease(self, mdb_path: str) -> NodeIdentity:
        """Verifies fencing ownership and renews lease_expires_at."""
        fingerprint = compute_mdb_fingerprint(mdb_path)
        identity = load_or_create_local_identity(self.identity_path, self.node_label, fingerprint)
        async with self._open_connection() as conn:
            await self._verify_or_bootstrap_on_conn(conn, identity)
        return identity
