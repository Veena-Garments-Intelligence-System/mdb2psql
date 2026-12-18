import asyncio
import codecs
from datetime import datetime
from decimal import Decimal
import json
import os
import struct
from unittest.mock import AsyncMock, MagicMock, patch

import pyodbc
import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from src.mdb_sync import main as main_module
from src.mdb_sync.config import Settings, settings
from src.mdb_sync.core.fencing import EX_CONFIG, FencingViolationError, NodeFencingManager
from src.mdb_sync.core.instance_lock import SingleInstanceError, SingleInstanceLock
from src.mdb_sync.core.introspector import introspect_mdb, map_access_type_to_pg
from src.mdb_sync.core.replicator import compute_multiset_hash, compute_row_hash
from src.mdb_sync.core.snapshot import (
    InsufficientDiskSpaceError,
    SnapshotManager,
    SnapshotTornError,
    VSSUnavailableError,
)
from src.mdb_sync.infrastructure.postgres import database as db_module
from src.mdb_sync.logging_config import configure_logging
from src.mdb_sync.scheduler.sync_scheduler import (
    SyncScheduler,
    _safe_odbc_timestamp_converter,
    default_open_mdb_readonly,
    register_mdb_codecs,
)
from src.mdb_sync.utils.health import perform_health_checks, scheduler_state, start_health_server
from src.mdb_sync.utils.metrics import REPLICATOR_FENCING_OK
from tests.conftest import FakeMDBConnection


def _build_sample_mdb(simulate_mdbtools: bool = False) -> FakeMDBConnection:
    mdb = FakeMDBConnection(simulate_mdbtools=simulate_mdbtools)

    # System table that MUST be excluded
    mdb.register_table(
        "MSysObjects",
        [("Id", "LONG", False), ("Name", "VARCHAR", True)],
        ["Id"],
        'CREATE TABLE "MSysObjects" ("Id" INTEGER PRIMARY KEY, "Name" TEXT)',
    )
    mdb.exec_write('INSERT INTO "MSysObjects" VALUES (1, \'internal\')')

    # Keyed table with exact Access casing/typos and all major types
    mdb.register_table(
        "BILL_MASTER",
        [
            ("Bill_ID", "COUNTER", False),
            ("Customer_Name", "VARCHAR", True),
            ("Fright", "CURRENCY", True),
            ("Rate", "DOUBLE", True),
            ("Short_Code", "SHORT", True),
            ("BILL_DATE", "DATETIME", True),
            ("is_Ok", "BIT", True),
            ("Raw_Blob", "LONGBINARY", True),
        ],
        ["Bill_ID"],
        """
        CREATE TABLE "BILL_MASTER" (
            "Bill_ID" INTEGER PRIMARY KEY,
            "Customer_Name" TEXT,
            "Fright" TEXT,
            "Rate" REAL,
            "Short_Code" INTEGER,
            "BILL_DATE" TEXT,
            "is_Ok" INTEGER,
            "Raw_Blob" BLOB
        )
        """,
    )
    mdb.exec_write(
        'INSERT INTO "BILL_MASTER" VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
        (1, "  Acme Corp  ", "150.2500", 12.5, 7, "2026-11-01T10:30:00", 1, b"\x01\x02\x03"),
    )
    mdb.exec_write(
        'INSERT INTO "BILL_MASTER" VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
        (2, "beta traders", "0.0000", 3.25, 0, "2026-11-02T00:00:00", 0, None),
    )

    # Keyless table allowing exact duplicate rows
    mdb.register_table(
        "Bill_Detail",
        [
            ("Bill_ID", "LONG", True),
            ("LR_Id", "LONG", True),
            ("Item_Name", "LONGCHAR", True),
            ("Qty", "DECIMAL", True),
        ],
        [],
        """
        CREATE TABLE "Bill_Detail" (
            "Bill_ID" INTEGER,
            "LR_Id" INTEGER,
            "Item_Name" TEXT,
            "Qty" TEXT
        )
        """,
    )
    mdb.exec_write('INSERT INTO "Bill_Detail" VALUES (?, ?, ?, ?)', (1, 10, "Widget A", "5.0000"))
    mdb.exec_write('INSERT INTO "Bill_Detail" VALUES (?, ?, ?, ?)', (1, 10, "Widget A", "5.0000"))
    mdb.exec_write('INSERT INTO "Bill_Detail" VALUES (?, ?, ?, ?)', (2, 20, "Gadget B", "2.5000"))

    # Composite PK table
    mdb.register_table(
        "Composite_Items",
        [
            ("LR_Id", "LONG", False),
            ("Bill_ID", "LONG", False),
            ("Note", "VARCHAR", True),
        ],
        ["LR_Id", "Bill_ID"],
        """
        CREATE TABLE "Composite_Items" (
            "LR_Id" INTEGER,
            "Bill_ID" INTEGER,
            "Note" TEXT,
            PRIMARY KEY ("LR_Id", "Bill_ID")
        )
        """,
    )
    mdb.exec_write('INSERT INTO "Composite_Items" VALUES (10, 1, \'first\')')
    return mdb


def _touch_mdb_file(path: str, payload: bytes) -> None:
    with open(path, "wb") as fh:
        fh.write(payload)
        fh.flush()
        os.fsync(fh.fileno())
    # Ensure st_mtime_ns advances distinctly even on coarse filesystems
    st = os.stat(path)
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))


def test_lossless_access_to_postgres_type_mapping():
    assert map_access_type_to_pg("COUNTER") == "BIGINT"
    assert map_access_type_to_pg("LONG") == "BIGINT"
    assert map_access_type_to_pg("SHORT") == "INTEGER"
    assert map_access_type_to_pg("BYTE") == "INTEGER"
    assert map_access_type_to_pg("DOUBLE") == "DOUBLE PRECISION"
    assert map_access_type_to_pg("SINGLE") == "DOUBLE PRECISION"
    assert map_access_type_to_pg("CURRENCY") == "NUMERIC(19,4)"
    assert map_access_type_to_pg("DECIMAL") == "NUMERIC(19,4)"
    assert map_access_type_to_pg("DATETIME") == "TIMESTAMP WITHOUT TIME ZONE"
    assert map_access_type_to_pg("BIT") == "BOOLEAN"
    assert map_access_type_to_pg("VARCHAR") == "TEXT"
    assert map_access_type_to_pg("LONGCHAR") == "TEXT"
    assert map_access_type_to_pg("GUID") == "TEXT"
    assert map_access_type_to_pg("BINARY") == "BYTEA"
    assert map_access_type_to_pg("LONGBINARY") == "BYTEA"


@pytest.mark.asyncio
async def test_empty_db_bootstrap(pg_test_db, tmp_path):
    """Test 1: Cold start creates _mdb_rep and exact-cased public tables matching Access schema and data."""
    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"mdb-v1")
    identity_file = tmp_path / "node_a" / "identity.json"

    fake_mdb = _build_sample_mdb()
    fencing = NodeFencingManager(pg_engine, str(identity_file), "node-a", lease_ttl_seconds=60)
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: fake_mdb,
        snapshot_dir=str(tmp_path / "snaps"),
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        results = await scheduler.run_once(force=True)

    assert len(results) == 3

    async with pg_engine.connect() as conn:
        # Verify _mdb_rep control-plane tables exist
        rep_tables = {
            r[0]
            for r in (
                await conn.execute(
                    text(
                        "SELECT table_name FROM information_schema.tables WHERE table_schema = '_mdb_rep'"
                    )
                )
            ).fetchall()
        }
        assert rep_tables == {"node_identity", "table_state", "row_hashes"}

        # Verify MSysObjects excluded and exact case-sensitive table names in public
        pub_tables = {
            r[0]
            for r in (
                await conn.execute(
                    text(
                        "SELECT table_name FROM information_schema.tables "
                        "WHERE table_schema = 'public' AND table_type = 'BASE TABLE'"
                    )
                )
            ).fetchall()
        }
        assert pub_tables == {"BILL_MASTER", "Bill_Detail", "Composite_Items"}

        # Verify exact column names, types, and ZERO synthetic metadata columns
        cols = (
            await conn.execute(
                text(
                    "SELECT column_name, data_type FROM information_schema.columns "
                    "WHERE table_schema = 'public' AND table_name = 'BILL_MASTER' "
                    "ORDER BY ordinal_position"
                )
            )
        ).fetchall()
        assert cols == [
            ("Bill_ID", "bigint"),
            ("Customer_Name", "text"),
            ("Fright", "numeric"),
            ("Rate", "double precision"),
            ("Short_Code", "integer"),
            ("BILL_DATE", "timestamp without time zone"),
            ("is_Ok", "boolean"),
            ("Raw_Blob", "bytea"),
        ]
        for col_name, _ in cols:
            assert not col_name.startswith("_rep_")
            assert not col_name.startswith("raw_")
            assert col_name not in ("is_processed", "checksum")

        # Verify exact unmodified raw data (including leading/trailing spaces & mixed case)
        bill_rows = [
            (*r[:-1], bytes(r[-1]) if r[-1] is not None else None)
            for r in (
                await conn.execute(
                    text(
                        'SELECT "Bill_ID", "Customer_Name", "Fright", "Rate", "Short_Code", "BILL_DATE", "is_Ok", "Raw_Blob" '
                        'FROM public."BILL_MASTER" ORDER BY "Bill_ID"'
                    )
                )
            ).fetchall()
        ]
        assert bill_rows == [
            (
                1,
                "  Acme Corp  ",
                Decimal("150.2500"),
                12.5,
                7,
                datetime(2026, 11, 1, 10, 30, 0),
                True,
                b"\x01\x02\x03",
            ),
            (
                2,
                "beta traders",
                Decimal("0.0000"),
                3.25,
                0,
                datetime(2026, 11, 2, 0, 0, 0),
                False,
                None,
            ),
        ]

        # Verify keyless table preserved exact duplicate rows
        detail_rows = (
            await conn.execute(
                text('SELECT "Bill_ID", "LR_Id", "Item_Name", "Qty" FROM public."Bill_Detail"')
            )
        ).fetchall()
        assert len(detail_rows) == 3
        assert detail_rows.count((1, 10, "Widget A", Decimal("5.0000"))) == 2


@pytest.mark.asyncio
async def test_cross_node_fencing_exit_78(pg_test_db, tmp_path):
    """Test 2: Starting Node B against Node A's Postgres DB exits with 78 and leaves Node A's data untouched."""
    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"mdb-node-a")
    identity_a_path = tmp_path / "node_a" / "identity.json"
    identity_b_path = tmp_path / "node_b" / "identity.json"

    fake_mdb_a = _build_sample_mdb()
    fencing_a = NodeFencingManager(pg_engine, str(identity_a_path), "node-a", lease_ttl_seconds=60)
    scheduler_a = SyncScheduler(
        fencing_manager=fencing_a,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: fake_mdb_a,
        snapshot_dir=str(tmp_path / "snaps"),
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        await scheduler_a.run_once(force=True)

    node_a_id = json.loads(identity_a_path.read_text(encoding="utf-8"))["node_id"]

    # Pre-create Node B's persistent identity with a different UUID and a different MDB
    mdb_b_file = tmp_path / "BillingB.mdb"
    _touch_mdb_file(str(mdb_b_file), b"mdb-node-b")
    fencing_b = NodeFencingManager(pg_engine, str(identity_b_path), "node-b", lease_ttl_seconds=60)

    with pytest.raises(FencingViolationError):
        await fencing_b.verify_or_bootstrap(str(mdb_b_file))

    assert REPLICATOR_FENCING_OK._value.get() == 0.0

    # Verify async_main() entrypoint exits with exact code 78 (EX_CONFIG)
    scheduler_b = SyncScheduler(
        fencing_manager=fencing_b,
        mdb_path=str(mdb_b_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: _build_sample_mdb(),
        snapshot_dir=str(tmp_path / "snaps_b"),
    )
    mock_srv = MagicMock()
    mock_srv.close = MagicMock()
    mock_srv.wait_closed = AsyncMock()
    with patch("src.mdb_sync.main.configure_logging"), \
         patch("src.mdb_sync.main.start_health_server", AsyncMock(return_value=mock_srv)), \
         patch("src.mdb_sync.main.init_db", AsyncMock()), \
         patch("src.mdb_sync.main.dispose_engine", AsyncMock()), \
         patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine), \
         patch("src.mdb_sync.main.SyncScheduler", return_value=scheduler_b), \
         pytest.raises(SystemExit) as exit_info:
        await main_module.async_main()

    assert exit_info.value.code == EX_CONFIG

    # Confirm Node A's node_identity and public data were untouched
    async with pg_engine.connect() as conn:
        db_node_id = (
            await conn.execute(
                text("SELECT node_id FROM _mdb_rep.node_identity WHERE singleton_id = 1")
            )
        ).scalar()
        assert db_node_id == node_a_id
        bill_count = (await conn.execute(text('SELECT COUNT(*) FROM public."BILL_MASTER"'))).scalar()
        assert bill_count == 2


@pytest.mark.asyncio
async def test_pure_mirror_fidelity_crud_and_schema_evolution(pg_test_db, tmp_path):
    """Test 3: Inserts, updates, hard deletes, and newly added columns replicate 1:1 into public."""
    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"mdb-initial")
    identity_file = tmp_path / "identity.json"

    fake_mdb = _build_sample_mdb()
    fencing = NodeFencingManager(pg_engine, str(identity_file), "node-a", lease_ttl_seconds=60)
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: fake_mdb,
        snapshot_dir=str(tmp_path / "snaps"),
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        await scheduler.run_once(force=True)

        # Mutate Access schema and rows:
        # 1. BILL_MASTER (keyed): add column, insert row 3, update row 1, hard delete row 2
        fake_mdb.add_column("BILL_MASTER", "Transport_Ref", "VARCHAR", "TEXT")
        fake_mdb.exec_write(
            'UPDATE "BILL_MASTER" SET "Customer_Name" = ?, "Fright" = ?, "is_Ok" = ?, "Transport_Ref" = ? WHERE "Bill_ID" = 1',
            ("Acme Updated", "250.7500", 0, "TR-01"),
        )
        fake_mdb.exec_write('DELETE FROM "BILL_MASTER" WHERE "Bill_ID" = 2')
        fake_mdb.exec_write(
            'INSERT INTO "BILL_MASTER" VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
            (3, "  New Party ", "99.9900", 8.0, 4, "2026-11-05T09:15:00", 1, None, "TR-03"),
        )

        # 2. Bill_Detail (keyless): add column, remove one duplicate, update row, insert new row
        fake_mdb.add_column("Bill_Detail", "HSN_Code", "LONG", "INTEGER")
        fake_mdb.exec_write(
            'DELETE FROM "Bill_Detail" WHERE rowid = (SELECT MIN(rowid) FROM "Bill_Detail" WHERE "Bill_ID" = 1)'
        )
        fake_mdb.exec_write('UPDATE "Bill_Detail" SET "Qty" = ?, "HSN_Code" = ? WHERE "Bill_ID" = 2', ("4.0000", 6109))
        fake_mdb.exec_write('INSERT INTO "Bill_Detail" VALUES (?, ?, ?, ?, ?)', (3, 30, "Item C", "1.0000", 6203))

        # 3. Composite_Items (composite PK): update existing + insert new
        fake_mdb.exec_write('UPDATE "Composite_Items" SET "Note" = \'edited\' WHERE "LR_Id" = 10 AND "Bill_ID" = 1')
        fake_mdb.exec_write('INSERT INTO "Composite_Items" VALUES (30, 3, \'third\')')

        _touch_mdb_file(str(mdb_file), b"mdb-mutated-v2")
        await scheduler.run_once()

    async with pg_engine.connect() as conn:
        # Verify additive column + exact CRUD in BILL_MASTER
        bm_rows = (
            await conn.execute(
                text(
                    'SELECT "Bill_ID", "Customer_Name", "Fright", "is_Ok", "Transport_Ref" '
                    'FROM public."BILL_MASTER" ORDER BY "Bill_ID"'
                )
            )
        ).fetchall()
        assert bm_rows == [
            (1, "Acme Updated", Decimal("250.7500"), False, "TR-01"),
            (3, "  New Party ", Decimal("99.9900"), True, "TR-03"),
        ]

        # Row 2 must also be removed from _mdb_rep.row_hashes
        bm_hash_count = (
            await conn.execute(
                text("SELECT COUNT(*) FROM _mdb_rep.row_hashes WHERE table_name = 'BILL_MASTER'")
            )
        ).scalar()
        assert bm_hash_count == 2

        # Verify keyless multiset mirror + additive column in Bill_Detail
        bd_rows = (
            await conn.execute(
                text(
                    'SELECT "Bill_ID", "LR_Id", "Item_Name", "Qty", "HSN_Code" '
                    'FROM public."Bill_Detail" ORDER BY "Bill_ID"'
                )
            )
        ).fetchall()
        assert bd_rows == [
            (1, 10, "Widget A", Decimal("5.0000"), None),
            (2, 20, "Gadget B", Decimal("4.0000"), 6109),
            (3, 30, "Item C", Decimal("1.0000"), 6203),
        ]

        # Verify composite PK mirror
        comp_rows = (
            await conn.execute(
                text('SELECT "LR_Id", "Bill_ID", "Note" FROM public."Composite_Items" ORDER BY "LR_Id", "Bill_ID"')
            )
        ).fetchall()
        assert comp_rows == [
            (10, 1, "edited"),
            (30, 3, "third"),
        ]


@pytest.mark.asyncio
async def test_mdbtools_unordered_scan_deterministic(pg_test_db, tmp_path):
    """Verify MDBTools mode sorts unordered scans in Python and computes true max_pk."""
    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"mdbtools-v1")
    identity_file = tmp_path / "identity.json"

    fake_mdb = _build_sample_mdb(simulate_mdbtools=True)
    fencing = NodeFencingManager(pg_engine, str(identity_file), "node-mdbtools")
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{MDBTools}",
        mdb_conn_factory=lambda _snap: fake_mdb,
        snapshot_dir=str(tmp_path / "snaps"),
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        await scheduler.run_once(force=True)

        fake_mdb.exec_write(
            'INSERT INTO "BILL_MASTER" VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
            (10, "Ten", "10.0000", 1.0, 1, "2026-11-10T00:00:00", 1, None),
        )
        fake_mdb.exec_write('DELETE FROM "BILL_MASTER" WHERE "Bill_ID" = 1')
        _touch_mdb_file(str(mdb_file), b"mdbtools-v2")
        await scheduler.run_once()

    async with pg_engine.connect() as conn:
        ids = [
            r[0]
            for r in (
                await conn.execute(text('SELECT "Bill_ID" FROM public."BILL_MASTER" ORDER BY "Bill_ID"'))
            ).fetchall()
        ]
        assert ids == [2, 10]
        max_pk = (
            await conn.execute(
                text("SELECT last_max_pk FROM _mdb_rep.table_state WHERE table_name = 'BILL_MASTER'")
            )
        ).scalar()
        assert max_pk == "10"


@pytest.mark.asyncio
async def test_keyed_tail_and_rolling_reconciliation(pg_test_db, tmp_path):
    """Verify full streaming hash diff catches historical updates and deletes."""
    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"tail-v1")
    identity_file = tmp_path / "identity.json"

    fake_mdb = FakeMDBConnection()
    fake_mdb.register_table(
        "Items",
        [("ID", "LONG", False), ("Val", "VARCHAR", True)],
        ["ID"],
        'CREATE TABLE "Items" ("ID" INTEGER PRIMARY KEY, "Val" TEXT)',
    )
    for i in range(1, 7):
        fake_mdb.exec_write('INSERT INTO "Items" VALUES (?, ?)', (i, f"v{i}"))

    fencing = NodeFencingManager(pg_engine, str(identity_file), "node-tail")
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: fake_mdb,
        snapshot_dir=str(tmp_path / "snaps"),
        reconcile_tail_window=2,
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        await scheduler.run_once(force=True)

        fake_mdb.exec_write('UPDATE "Items" SET "Val" = \'v1_hist\' WHERE "ID" = 1')
        fake_mdb.exec_write('UPDATE "Items" SET "Val" = \'v6_tail\' WHERE "ID" = 6')
        fake_mdb.exec_write('DELETE FROM "Items" WHERE "ID" = 2')
        _touch_mdb_file(str(mdb_file), b"tail-v2")
        await scheduler.run_once()

    async with pg_engine.connect() as conn:
        rows = (
            await conn.execute(text('SELECT "ID", "Val" FROM public."Items" ORDER BY "ID"'))
        ).fetchall()
        assert rows == [
            (1, "v1_hist"),
            (3, "v3"),
            (4, "v4"),
            (5, "v5"),
            (6, "v6_tail"),
        ]


@pytest.mark.asyncio
async def test_scheduler_watchdog_debounce_and_stat_gate(pg_test_db, tmp_path):
    """Verify watchdog triggers debounced replication and stat gate skips unchanged cycles while renewing lease."""
    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"watch-v1")
    identity_file = tmp_path / "identity.json"

    fake_mdb = _build_sample_mdb()
    fencing = NodeFencingManager(pg_engine, str(identity_file), "node-watch", lease_ttl_seconds=60)
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: fake_mdb,
        debounce_ms=200,
        max_poll_seconds=5.0,
        snapshot_dir=str(tmp_path / "snaps"),
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        first = await scheduler.run_once(force=True)
        assert len(first) == 3

        # Unchanged file -> stat gate skips copy/ODBC work
        skipped = await scheduler.run_once(force=False)
        assert skipped == []

        # Debounced FS event simulation
        scheduler._mark_dirty()
        await asyncio.sleep(0.05)
        scheduler._mark_dirty()
        t_start = asyncio.get_running_loop().time()
        await scheduler._wait_debounced()
        elapsed = asyncio.get_running_loop().time() - t_start
        assert elapsed >= 0.18
        assert not scheduler._dirty_event.is_set()


@pytest.mark.asyncio
async def test_multiset_hash_sensitivity_and_database_config():
    """Verify BLAKE2b multiset hash, async pool settings, PG* config building, and async health server."""
    h1 = compute_row_hash((1, "A"))
    h2 = compute_row_hash((1, "a"))
    assert h1 != h2
    assert compute_multiset_hash([h1]) != compute_multiset_hash([h1, h1])

    assert settings.DB_POOL_SIZE == 5
    assert settings.DB_MAX_OVERFLOW == 5
    assert settings.DB_CONNECT_TIMEOUT == 10
    assert settings.DB_STATEMENT_TIMEOUT_MS == 30000
    assert settings.DB_LOCK_TIMEOUT_MS == 5000

    eng = db_module.get_engine()
    assert eng.pool.size() == 5
    assert eng.pool._max_overflow == 5

    # Verify discrete PG* URL construction handles special characters and Azure SSL
    pg_settings = Settings(
        _env_file=None,
        PGHOST="vgis-prod-db.postgres.database.azure.com",
        PGUSER="veenaProdAdmin",
        PGPORT=5432,
        PGDATABASE="packing_slip",
        PGPASSWORD="P@ss#w0rd/1?2%",
    )
    async_url = pg_settings.postgres_sqlalchemy_url
    assert async_url.drivername == "postgresql+asyncpg"
    assert async_url.host == "vgis-prod-db.postgres.database.azure.com"
    assert async_url.username == "veenaProdAdmin"
    assert async_url.password == "P@ss#w0rd/1?2%"
    assert async_url.database == "packing_slip"
    assert async_url.query.get("ssl") == "require"
    assert pg_settings.build_postgres_url(async_driver=False).query.get("sslmode") == "require"

    # Verify async health server responds cleanly over TCP
    with patch.object(settings, "HEALTH_HOST", "127.0.0.1"), patch.object(settings, "HEALTH_PORT", 0):
        srv = await start_health_server()
        try:
            port = srv.sockets[0].getsockname()[1]
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET /liveness HTTP/1.1\r\nHost: localhost\r\n\r\n")
            await writer.drain()
            raw_resp = await reader.read(4096)
            writer.close()
            await writer.wait_closed()
            assert b"HTTP/1.1 " in raw_resp
            assert b"scheduler_alive" in raw_resp
        finally:
            srv.close()
            await srv.wait_closed()


def test_mdbtools_hy000_catalog_fallback_and_utf8_encoding():
    """Simulate libmdbodbc HY000 on cursor.tables()/columns()/primaryKeys() and verify CLI fallback."""
    # 1. Verify UTF-8 encoding setup on MDBTools connections
    mock_pyodbc_conn = MagicMock()
    with patch("src.mdb_sync.scheduler.sync_scheduler.pyodbc.connect", return_value=mock_pyodbc_conn):
        conn = default_open_mdb_readonly("/tmp/fake.mdb", "{MDBTools}")
    assert conn is mock_pyodbc_conn
    mock_pyodbc_conn.setdecoding.assert_any_call(pyodbc.SQL_CHAR, encoding="utf-8")
    mock_pyodbc_conn.setdecoding.assert_any_call(pyodbc.SQL_WCHAR, encoding="utf-8")
    mock_pyodbc_conn.setencoding.assert_called_once_with(encoding="utf-8")

    # 2. Verify cursor.tables() called WITHOUT tableType= and falls back to mdb-tables/mdb-schema on HY000
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value = mock_cur

    def tables_side_effect(*args, **kwargs):
        assert "tableType" not in kwargs
        raise pyodbc.Error("HY000", "The driver did not supply an error!")

    mock_cur.tables.side_effect = tables_side_effect
    mock_cur.columns.side_effect = pyodbc.Error("HY000", "Column TABLE_TYPE lost")
    mock_cur.primaryKeys.side_effect = pyodbc.Error("HY000", "SQLPrimaryKeys unsupported")
    mock_cur.statistics.side_effect = pyodbc.Error("HY000", "SQLStatistics unsupported")

    access_ddl = """
    CREATE TABLE [BILL_MASTER]
     (
        [Bill_ID] Long Integer NOT NULL,
        [Customer_Name] Text (255),
        [Fright] Currency
    );
    CREATE TABLE [Bill_Detail]
     (
        [Bill_ID] Long Integer,
        [Qty] Double
    );
    """
    pg_ddl = """
    ALTER TABLE "bill_master" ADD CONSTRAINT "bill_master_pkey" PRIMARY KEY ("bill_id");
    """

    def fake_check_output(cmd, text=True):
        if cmd[0] == "mdb-tables":
            return "MSysObjects\n~TMPCLP123\nBILL_MASTER\nBill_Detail\n"
        if cmd[0] == "mdb-schema" and len(cmd) == 2:
            return access_ddl
        if cmd[0] == "mdb-schema" and len(cmd) == 3 and cmd[2] == "postgres":
            return pg_ddl
        raise AssertionError(f"Unexpected cmd: {cmd}")

    with patch("src.mdb_sync.core.introspector.subprocess.check_output", side_effect=fake_check_output):
        catalog = introspect_mdb(mock_conn, mdb_path="/tmp/fake.mdb", is_mdbtools=True)

    assert [t.name for t in catalog] == ["BILL_MASTER", "Bill_Detail"]
    assert catalog[0].pk_columns == ["Bill_ID"]
    assert [(c.name, c.pg_type) for c in catalog[0].columns] == [
        ("Bill_ID", "BIGINT"),
        ("Customer_Name", "TEXT"),
        ("Fright", "NUMERIC(19,4)"),
    ]
    assert catalog[1].pk_columns == []


@pytest.mark.asyncio
async def test_scheduler_isolates_pyodbc_error_from_postgres_reset(tmp_path):
    """Verify pyodbc.Error does not call recreate_db_engine(), while SQLAlchemyError does."""
    fencing = MagicMock()
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(tmp_path / "Billing.mdb"),
        max_poll_seconds=0.01,
        failure_backoff_base_seconds=0.01,
    )

    call_count = 0

    async def fake_run_once(force=False):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise pyodbc.Error("HY000", "The driver did not supply an error!")
        if call_count == 2:
            raise OperationalError("SELECT 1", {}, Exception("PG connection lost"))
        scheduler.stop()
        return []

    scheduler.run_once = fake_run_once  # type: ignore[method-assign]

    with patch("src.mdb_sync.scheduler.sync_scheduler.postgres_breaker.is_available", return_value=True), \
         patch("src.mdb_sync.scheduler.sync_scheduler.recreate_db_engine", new_callable=AsyncMock) as mock_recreate:
        await scheduler.start()

    assert mock_recreate.call_count == 1


def test_safe_odbc_timestamp_converter_handles_corrupted_dates():
    """Verify invalid Access dates (e.g. Feb 30 or zero dates) return None instead of crashing fetchall()."""
    valid_ts = struct.pack("<hhhhhhI", 2024, 5, 18, 14, 30, 5, 123000000)
    assert _safe_odbc_timestamp_converter(valid_ts) == datetime(2024, 5, 18, 14, 30, 5, 123000)

    invalid_day_ts = struct.pack("<hhhhhhI", 2020, 2, 30, 0, 0, 0, 0)
    assert _safe_odbc_timestamp_converter(invalid_day_ts) is None

    zero_ts = struct.pack("<hhhhhhI", 0, 0, 0, 0, 0, 0, 0)
    assert _safe_odbc_timestamp_converter(zero_ts) is None

    valid_date = struct.pack("<hhh", 2025, 12, 31)
    assert _safe_odbc_timestamp_converter(valid_date) == datetime(2025, 12, 31)

    invalid_date = struct.pack("<hhh", 2021, 4, 31)
    assert _safe_odbc_timestamp_converter(invalid_date) is None


def test_access_driver_registers_and_configures_tolerant_codecs():
    """Verify Windows Access ODBC connections configure surrogate-safe WCHAR/WMETADATA and CHAR codecs."""
    mock_pyodbc_conn = MagicMock()
    with patch("src.mdb_sync.scheduler.sync_scheduler.pyodbc.connect", return_value=mock_pyodbc_conn):
        conn = default_open_mdb_readonly(
            r"D:\PACKING SLIP\Billing.mdb",
            "{Microsoft Access Driver (*.mdb, *.accdb)}",
        )
    assert conn is mock_pyodbc_conn

    expected_wchar = (
        "mdb_utf32_le_replace" if getattr(pyodbc, "SQLWCHAR_SIZE", 2) == 4 else "mdb_utf16_le_replace"
    )
    mock_pyodbc_conn.setdecoding.assert_any_call(
        pyodbc.SQL_CHAR, encoding="mdb_char_replace", ctype=pyodbc.SQL_CHAR
    )
    mock_pyodbc_conn.setdecoding.assert_any_call(
        pyodbc.SQL_WCHAR, encoding=expected_wchar, ctype=pyodbc.SQL_WCHAR
    )
    mock_pyodbc_conn.setdecoding.assert_any_call(
        pyodbc.SQL_WMETADATA, encoding=expected_wchar, ctype=pyodbc.SQL_WCHAR
    )

    register_mdb_codecs()
    # Registered codecs must work via codecs.lookup / PyUnicode_Decode
    assert codecs.lookup("mdb_utf16_le_replace").name == "mdb_utf16_le_replace"
    assert codecs.lookup("mdb_char_replace").name == "mdb_char_replace"

    # Unpaired UTF-16 surrogate at byte position 40-41 (matching production Access SQLColumns error)
    raw_with_surrogate = ("A" * 20).encode("utf-16-le") + b"\x00\xd8" + "B".encode("utf-16-le")
    decoded = raw_with_surrogate.decode("mdb_utf16_le_replace")
    assert decoded == ("A" * 20) + "\ufffdB"
    # Must encode cleanly to UTF-8 for PostgreSQL without surrogate errors
    decoded.encode("utf-8")

    # Valid surrogate pairs (emoji) and Unicode preserved
    valid_unicode = "Café ₹ 😀".encode("utf-16-le")
    assert valid_unicode.decode("mdb_utf16_le_replace") == "Café ₹ 😀"

    # NUL-terminated driver buffer with trailing invalid surrogate bytes truncated cleanly
    nul_trailing_garbage = "ColName".encode("utf-16-le") + b"\x00\x00\x00\xd8\xff"
    assert nul_trailing_garbage.decode("mdb_utf16_le_replace") == "ColName"

    # Windows Access ODBC SQLTables/SQLColumns single-byte ASCII buffers decoded cleanly
    # (prevents \u5953\u5453... / \u4154\u4c42\ufffd mojibake on SYSTEM TABLE, TABLE, VIEW, etc.)
    assert b"SYSTEM TABLE".decode("mdb_utf16_le_replace") == "SYSTEM TABLE"
    assert b"TABLE".decode("mdb_utf16_le_replace") == "TABLE"
    assert b"VIEW".decode("mdb_utf16_le_replace") == "VIEW"
    assert b"MSysAccessStorage".decode("mdb_utf16_le_replace") == "MSysAccessStorage"
    assert b"BILL_MASTER\x00\x99\xff".decode("mdb_utf16_le_replace") == "BILL_MASTER"
    assert b"Y".decode("mdb_utf16_le_replace") == "Y"
    # True 1-char & 2-char UTF-16-LE ASCII still decode cleanly as UTF-16-LE
    assert "A".encode("utf-16-le").decode("mdb_utf16_le_replace") == "A"
    assert "AB".encode("utf-16-le").decode("mdb_utf16_le_replace") == "AB"

    # Narrow CHAR codec handles UTF-8, Windows-1252, and trailing NUL garbage
    assert "Café".encode("utf-8").decode("mdb_char_replace") == "Café"
    assert b"caf\xe9\x00\x92garbage".decode("mdb_char_replace") == "café"


def test_snapshot_manager_concurrent_write_detection_direct_and_vss(tmp_path):
    """Verify verified-copy torn detection, direct mode, and Windows VSS shadow copy + fallback."""
    src_mdb = tmp_path / "Billing.mdb"
    src_mdb.write_bytes(b"VALID_MDB_HEADER_AND_PAGES")
    snap_dir = tmp_path / "snaps"

    # 1. Direct mode yields live path without copying or unlinking it
    with SnapshotManager.create_snapshot(str(src_mdb), snapshot_dir=str(snap_dir), mode="direct") as p:
        assert p == str(src_mdb)
    assert src_mdb.exists()

    # 2. Copy mode detects mid-copy stat change, retries, and succeeds once stable
    stats = iter([(26, 100), (27, 200), (27, 200), (27, 200)])
    with patch.object(SnapshotManager, "get_file_stat", side_effect=lambda _: next(stats)):
        with SnapshotManager.create_snapshot(
            str(src_mdb),
            snapshot_dir=str(snap_dir),
            mode="copy",
            retry_attempts=2,
            retry_delay_seconds=0.0,
        ) as p:
            assert p != str(src_mdb)
            assert os.path.exists(p)
        assert not os.path.exists(p)

    # 3. Copy mode raises SnapshotTornError if source changes on every attempt
    changing_stats = iter([(10, 1), (10, 2), (10, 3), (10, 4)])
    with patch.object(SnapshotManager, "get_file_stat", side_effect=lambda _: next(changing_stats)):
        with pytest.raises(SnapshotTornError):
            with SnapshotManager.create_snapshot(
                str(src_mdb),
                snapshot_dir=str(snap_dir),
                mode="copy",
                retry_attempts=2,
                retry_delay_seconds=0.0,
            ):
                pass
    assert list(snap_dir.glob("mdb_rep_snap_*.mdb")) == []

    # 4. Windows VSS snapshot path copies from frozen shadow and cleans up shadow before yielding
    vss_backing = tmp_path / "vss_device" / "ESTIMATE SLIP" / "Billing.mdb"
    vss_backing.parent.mkdir(parents=True)
    vss_backing.write_bytes(b"FROZEN_VSS_CONTENT")
    deleted_shadows: list[str] = []

    def fake_vss_copy(source_path, dest_path):
        assert source_path == r"\\?\GLOBALROOT\Device\HarddiskVolumeShadowCopy7\ESTIMATE SLIP\Billing.mdb"
        with open(dest_path, "wb") as fh:
            fh.write(vss_backing.read_bytes())

    with patch("src.mdb_sync.core.snapshot.os.name", "nt"), \
         patch("src.mdb_sync.core.snapshot._is_fixed_windows_volume", return_value=True), \
         patch(
             "src.mdb_sync.core.snapshot._create_vss_shadow",
             return_value=("{SHADOW-1}", r"\\?\GLOBALROOT\Device\HarddiskVolumeShadowCopy7"),
         ), \
         patch("src.mdb_sync.core.snapshot._delete_vss_shadow", side_effect=deleted_shadows.append), \
         patch("src.mdb_sync.core.snapshot._copy_file_with_retries", side_effect=fake_vss_copy):
        with SnapshotManager.create_snapshot(
            r"G:\ESTIMATE SLIP\Billing.mdb",
            snapshot_dir=str(snap_dir),
            mode="auto",
        ) as p:
            assert deleted_shadows == ["{SHADOW-1}"]
            with open(p, "rb") as fh:
                assert fh.read() == b"FROZEN_VSS_CONTENT"

    # 5. Auto mode falls back to verified copy when VSS is unavailable (e.g., network drive)
    SnapshotManager._vss_fallback_logged = False
    with patch("src.mdb_sync.core.snapshot.os.name", "nt"), \
         patch(
             "src.mdb_sync.core.snapshot._snapshot_via_vss",
             side_effect=VSSUnavailableError("Volume G:\\ is not a local fixed disk"),
         ):
        with SnapshotManager.create_snapshot(
            str(src_mdb),
            snapshot_dir=str(snap_dir),
            mode="auto",
            retry_attempts=1,
            retry_delay_seconds=0.0,
        ) as p:
            with open(p, "rb") as fh:
                assert fh.read() == b"VALID_MDB_HEADER_AND_PAGES"


@pytest.mark.asyncio
async def test_scheduler_retries_transient_1206_torn_snapshot(pg_test_db, tmp_path):
    """Verify SyncScheduler retries -1206 torn-snapshot failures within run_once() and succeeds."""
    pg_engine, _ = pg_test_db
    mdb = _build_sample_mdb()
    mdb_file = tmp_path / "Billing.mdb"
    mdb_file.write_bytes(b"initial")

    fencing = NodeFencingManager(pg_engine, str(tmp_path / "identity.json"), "node-1206", 60)
    attempts = 0

    def flaky_conn_factory(_snap_path: str):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise pyodbc.Error(
                "HY000",
                "[HY000] [Microsoft][ODBC Microsoft Access Driver] Cannot open database '(unknown)'. (-1206)",
            )
        return mdb

    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=flaky_conn_factory,
        snapshot_dir=str(tmp_path / "snaps"),
        snapshot_mode="copy",
        snapshot_retry_attempts=3,
        snapshot_retry_delay_seconds=0.0,
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        results = await scheduler.run_once(force=True)
    assert attempts == 2
    assert len(results) == 3
    assert scheduler_state.last_cycle_status == "SUCCESS"


def test_safe_odbc_timestamp_converter_decodes_access_ole_and_text_dates():
    """Verify 8-byte Access OLE Automation Dates, text timestamps, and invalid payloads."""
    # 2026-12-14 15:30:00 in OLE Automation days since 1899-12-30
    target = datetime(2026, 12, 14, 15, 30, 0)
    oa_days = (target - datetime(1899, 12, 30)).total_seconds() / 86400.0
    ole_bytes = struct.pack("<d", oa_days)
    decoded_ole = _safe_odbc_timestamp_converter(ole_bytes)
    assert decoded_ole is not None
    assert abs((decoded_ole - target).total_seconds()) < 1e-3

    # NaN / Inf / out-of-range OLE dates return None safely
    assert _safe_odbc_timestamp_converter(struct.pack("<d", float("nan"))) is None
    assert _safe_odbc_timestamp_converter(struct.pack("<d", float("inf"))) is None
    assert _safe_odbc_timestamp_converter(struct.pack("<d", 1e12)) is None

    # ASCII / UTF-8 / Date/Time Extended 7-digit fractional timestamps
    assert _safe_odbc_timestamp_converter(b"2026-12-14 09:45:12\x00") == datetime(2026, 12, 14, 9, 45, 12)
    assert _safe_odbc_timestamp_converter(b"2026-12-14 09:45:12.1234567\x00") == datetime(
        2026, 12, 14, 9, 45, 12, 123456
    )
    assert _safe_odbc_timestamp_converter(b"2026-12-14") == datetime(2026, 12, 14, 0, 0, 0)

    # Unrecognized garbage bytes log once and return None
    assert _safe_odbc_timestamp_converter(b"\xff\xfe\xfd\xfc\xfb") is None


@pytest.mark.asyncio
async def test_read_indexes_and_periodic_reconcile_on_stale_stat(pg_test_db, tmp_path):
    """Verify ensure_pg_schema creates operational read indexes and force_reconcile_seconds catches stale mtime."""
    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"idx-v1")
    identity_file = tmp_path / "identity.json"

    fake_mdb = _build_sample_mdb()
    fencing = NodeFencingManager(pg_engine, str(identity_file), "node-idx", lease_ttl_seconds=60)
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: fake_mdb,
        force_reconcile_seconds=0.05,
        snapshot_dir=str(tmp_path / "snaps"),
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        await scheduler.run_once(force=True)

        async with pg_engine.connect() as conn:
            idx_cols = (
                await conn.execute(
                    text(
                        "SELECT tablename, indexdef FROM pg_indexes "
                        "WHERE schemaname = 'public' AND tablename IN ('BILL_MASTER', 'Bill_Detail')"
                    )
                )
            ).fetchall()
        idx_defs = " ".join(d for _, d in idx_cols)
        assert '"BILL_DATE"' in idx_defs
        assert '"Bill_ID"' in idx_defs

        # Mutate in-memory MDB WITHOUT updating file mtime/size; periodic reconcile still catches it
        fake_mdb.exec_write(
            'INSERT INTO "BILL_MASTER" VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
            (99, "Stale Stat Corp", "42.0000", 1.0, 2, "2026-12-15T00:00:00", 1, None),
        )
        await asyncio.sleep(0.06)
        reconciled = await scheduler.run_once(force=False)
        assert len(reconciled) == 3

        async with pg_engine.connect() as conn:
            row99 = (
                await conn.execute(
                    text('SELECT "Customer_Name" FROM public."BILL_MASTER" WHERE "Bill_ID" = 99')
                )
            ).scalar()
        assert row99 == "Stale Stat Corp"


def test_direct_readonly_odbc_creates_zero_temp_files_and_disk_check(tmp_path):
    """Verify default direct mode passes ReadOnly=1 without copying, and opt-in copy checks >=2x disk."""
    mock_pyodbc_conn = MagicMock()
    with patch("src.mdb_sync.scheduler.sync_scheduler.pyodbc.connect", return_value=mock_pyodbc_conn) as mock_connect:
        default_open_mdb_readonly(
            r"D:\PACKING SLIP\Billing.mdb",
            "{Microsoft Access Driver (*.mdb, *.accdb)}",
        )
    mock_connect.assert_called_once_with(
        r"DRIVER={Microsoft Access Driver (*.mdb, *.accdb)};DBQ=D:\PACKING SLIP\Billing.mdb;ReadOnly=1;",
        readonly=True,
    )

    from src.mdb_sync.config import Settings

    default_settings = Settings(_env_file=None)
    assert default_settings.USE_SNAPSHOT_COPY is False
    assert default_settings.SNAPSHOT_MODE == "direct"
    assert settings.USE_SNAPSHOT_COPY is False

    src_mdb = tmp_path / "Billing.mdb"
    src_mdb.write_bytes(b"X" * 1000)
    snap_dir = tmp_path / "snaps"
    snap_dir.mkdir()

    # Direct mode never calls _snapshot_via_vss or _copy_to_temp and creates zero temp files
    with patch("src.mdb_sync.core.snapshot._snapshot_via_vss") as mock_vss, \
         patch("src.mdb_sync.core.snapshot._copy_to_temp") as mock_copy:
        with SnapshotManager.create_snapshot(
            str(src_mdb),
            snapshot_dir=str(snap_dir),
            mode="auto",
            use_snapshot_copy=False,
        ) as path:
            assert path == str(src_mdb)
    mock_vss.assert_not_called()
    mock_copy.assert_not_called()
    assert list(snap_dir.glob("*")) == []

    # Opt-in copy checks free disk space >= 2x source file size before copying
    with patch("src.mdb_sync.core.snapshot.shutil.disk_usage", return_value=MagicMock(free=1500)):
        with pytest.raises(InsufficientDiskSpaceError):
            with SnapshotManager.create_snapshot(
                str(src_mdb),
                snapshot_dir=str(snap_dir),
                mode="copy",
                use_snapshot_copy=True,
            ):
                pass
    assert list(snap_dir.glob("mdb_rep_snap_*.mdb")) == []


@pytest.mark.asyncio
async def test_noop_sync_zero_postgres_writes_and_normalized_hashing(pg_test_db, tmp_path):
    """Verify hash normalization avoids false updates and unchanged cycles perform zero Postgres data writes."""
    from datetime import timezone
    from sqlalchemy import event

    # 1. Normalization consistency for NULL, Decimal, datetime, and whitespace
    assert compute_row_hash((None, Decimal("150.2500"), datetime(2026, 11, 1, 10, 30), "  Acme Corp  ")) == (
        compute_row_hash((None, Decimal("150.25"), datetime(2026, 11, 1, 10, 30, 0, tzinfo=timezone.utc), "Acme Corp"))
    )
    assert compute_row_hash((Decimal("0.0000"),)) == compute_row_hash((Decimal("0"),))

    # 2. Full cycle followed by no-op forced cycle must issue zero INSERT/UPDATE/DELETE to PG
    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"noop-v1")
    identity_file = tmp_path / "identity.json"

    fake_mdb = _build_sample_mdb()
    fencing = NodeFencingManager(pg_engine, str(identity_file), "node-noop", lease_ttl_seconds=60)
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: fake_mdb,
        batch_size=1,  # Exercises streaming cursor.fetchmany() across multiple batches
        snapshot_dir=str(tmp_path / "snaps"),
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        first_res = await scheduler.run_once(force=True)
        assert any(r.inserted > 0 for r in first_res)

        write_stmts: list[str] = []

        def _before_exec(conn, cursor, statement, parameters, context, executemany):
            upper = statement.lstrip().upper()
            if upper.startswith(("INSERT", "UPDATE", "DELETE")) and "_mdb_rep.node_identity" not in statement:
                write_stmts.append(statement)

        event.listen(pg_engine.sync_engine, "before_cursor_execute", _before_exec)
        from src.mdb_sync.core.replicator import PureMirrorReplicator

        orig_get_raw = PureMirrorReplicator._get_raw_asyncpg_conn
        raw_writes: list[str] = []

        async def _spied_raw(pg_conn):
            raw = await orig_get_raw(pg_conn)

            class _WriteSpy:
                def __getattr__(self, name):
                    return getattr(raw, name)

                async def execute(self, query, *args, **kwargs):
                    if query.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")):
                        raw_writes.append(query)
                    return await raw.execute(query, *args, **kwargs)

                async def executemany(self, command, args, **kwargs):
                    raw_writes.append(command)
                    return await raw.executemany(command, args, **kwargs)

                async def copy_records_to_table(self, *args, **kwargs):
                    raw_writes.append("COPY")
                    return await raw.copy_records_to_table(*args, **kwargs)

            return _WriteSpy()

        try:
            with patch.object(PureMirrorReplicator, "_get_raw_asyncpg_conn", side_effect=_spied_raw):
                noop_res = await scheduler.run_once(force=True)
        finally:
            event.remove(pg_engine.sync_engine, "before_cursor_execute", _before_exec)

        assert all(r.inserted == 0 and r.updated == 0 and r.deleted == 0 for r in noop_res)
        assert write_stmts == []
        assert raw_writes == []


@pytest.mark.asyncio
async def test_single_instance_lock_exponential_backoff_health_and_log_rotation(tmp_path, monkeypatch):
    """Verify single-instance lock, 15s->30s->60s->120s->300s backoff, /health degradation, and log rotation."""
    # 1. Single-instance lock prevents concurrent duplicate startup
    lock_file = tmp_path / "mdb_sync.lock"
    lock1 = SingleInstanceLock(str(lock_file))
    lock2 = SingleInstanceLock(str(lock_file))
    lock1.acquire()
    try:
        with pytest.raises(SingleInstanceError):
            lock2.acquire()
    finally:
        lock1.release()
    # Released cleanly -> re-acquirable
    lock2.acquire()
    lock2.release()

    # 2. RotatingFileHandler configured at 10MB / 5 backups
    monkeypatch.chdir(tmp_path)
    configure_logging()
    import logging
    from logging.handlers import RotatingFileHandler

    rotating_handlers = [h for h in logging.getLogger().handlers if isinstance(h, RotatingFileHandler)]
    assert len(rotating_handlers) == 1
    assert rotating_handlers[0].maxBytes == 10 * 1024 * 1024
    assert rotating_handlers[0].backupCount == 5

    # 3. Exponential failure backoff schedule & health check degradation
    fencing = MagicMock()
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(tmp_path / "Billing.mdb"),
        failure_backoff_base_seconds=15.0,
        failure_backoff_max_seconds=300.0,
    )
    assert [scheduler._compute_failure_backoff(n) for n in range(1, 7)] == [
        15.0,
        30.0,
        60.0,
        120.0,
        240.0,
        300.0,
    ]

    waited: list[float] = []
    attempts = 0

    async def failing_run_once(force=False):
        nonlocal attempts
        attempts += 1
        raise pyodbc.Error("HY000", "Transient Access error")

    async def fake_wait_or_stop(timeout: float) -> bool:
        waited.append(timeout)
        if len(waited) >= 6:
            scheduler._stop_event.set()
            return True
        return False

    scheduler.run_once = failing_run_once  # type: ignore[method-assign]
    scheduler._wait_or_stop = fake_wait_or_stop  # type: ignore[method-assign]

    with patch("src.mdb_sync.scheduler.sync_scheduler.postgres_breaker.is_available", return_value=True):
        await scheduler.start()

    assert waited == [15.0, 30.0, 60.0, 120.0, 240.0, 300.0]
    assert scheduler_state.consecutive_failures == 6

    with patch("src.mdb_sync.utils.health.check_postgres", AsyncMock(return_value=True)), \
         patch("src.mdb_sync.utils.health.check_mdb", return_value=(True, "OK")), \
         patch("src.mdb_sync.utils.health.check_control_plane", AsyncMock(return_value=(True, "3 tracked tables"))), \
         patch.object(scheduler_state, "thread", MagicMock(is_alive=MagicMock(return_value=True))), \
         patch.object(scheduler_state, "fencing_ok", True):
        is_healthy, payload = await perform_health_checks()
    assert is_healthy is False
    assert payload["status"] == "DOWN"
    assert payload["components"]["scheduler"]["consecutive_failures"] == 6
    scheduler_state.consecutive_failures = 0
    scheduler_state.last_error = None
    scheduler_state.task = None


def test_introspect_mdb_raises_on_empty_user_catalog() -> None:
    import os
    from types import SimpleNamespace
    from typing import Any

    from src.mdb_sync.core.introspector import introspect_mdb
    from src.mdb_sync.scheduler.sync_scheduler import default_open_mdb_readonly

    # 1. Truly empty MDB (0 tables returned) must raise rather than silently succeeding
    empty_conn = FakeMDBConnection()
    with pytest.raises(RuntimeError, match="Introspected 0 user tables"):
        introspect_mdb(empty_conn, mdb_path="D:/PACKING SLIP/Billing.mdb", is_mdbtools=False)

    # 2. Non-TABLE entries (system tables / linked tables) must not silently pass as empty sync
    fake_rows = [
        SimpleNamespace(table_name="MSysObjects", table_type="SYSTEM TABLE"),
        SimpleNamespace(table_name="BILL_MASTER", table_type="LINK"),
    ]
    non_table_cursor = MagicMock()
    non_table_cursor.tables.return_value = fake_rows
    non_table_conn = MagicMock()
    non_table_conn.cursor.return_value = non_table_cursor
    with pytest.raises(RuntimeError, match="Introspected 0 user tables"):
        introspect_mdb(non_table_conn, mdb_path="D:/PACKING SLIP/Billing.mdb", is_mdbtools=False)

    # 3. Verify Windows-style DBQ path is normalized before passing to pyodbc.connect
    captured: dict[str, Any] = {}

    def fake_connect(conn_str: str, **kwargs: Any) -> MagicMock:
        captured["conn_str"] = conn_str
        captured["kwargs"] = kwargs
        return MagicMock()

    with patch("src.mdb_sync.scheduler.sync_scheduler.pyodbc.connect", side_effect=fake_connect):
        default_open_mdb_readonly("D:/PACKING SLIP//Billing.mdb", "{Microsoft Access Driver (*.mdb, *.accdb)}")

    expected_path = os.path.normpath("D:/PACKING SLIP//Billing.mdb")
    assert f"DBQ={expected_path};ReadOnly=1;" in captured["conn_str"]
    assert captured["kwargs"].get("readonly") is True


@pytest.mark.asyncio
async def test_mid_table_pg_disconnect_rolls_back_only_active_table_and_retries(pg_test_db, tmp_path):
    """Verify mid-table PG drop rolls back only that table, resets pool once, and retries cleanly."""
    from typing import Any

    import asyncpg

    from src.mdb_sync.core.fencing import NodeFencingManager
    from src.mdb_sync.core.introspector import ensure_pg_schema, introspect_mdb
    from src.mdb_sync.core.replicator import PureMirrorReplicator

    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"pg-drop-v1")
    fake_mdb = _build_sample_mdb()

    fencing = NodeFencingManager(pg_engine, str(tmp_path / "identity.json"), "node-drop", lease_ttl_seconds=60)
    await fencing.verify_or_bootstrap(str(mdb_file))
    catalog = introspect_mdb(fake_mdb, mdb_path=str(mdb_file), is_mdbtools=False)
    async with pg_engine.begin() as conn:
        await ensure_pg_schema(conn, catalog)

    reset_calls = 0

    async def fake_reset() -> None:
        nonlocal reset_calls
        reset_calls += 1

    replicator = PureMirrorReplicator(
        engine=pg_engine,
        on_transient_sink_error=fake_reset,
        retry_backoffs=(0.01, 0.02),
    )

    bill_master = next(t for t in catalog if t.name == "BILL_MASTER")
    bill_detail = next(t for t in catalog if t.name == "Bill_Detail")

    # 1. Table 1 commits cleanly first
    res_bm = await replicator.replicate_table(fake_mdb, bill_master, is_mdbtools=False)
    assert res_bm.inserted == 2

    # 2. Simulate PG drop inside Table 2's transaction right after COPY inserts rows
    original_get_raw = replicator._get_raw_asyncpg_conn
    drop_once = True

    class _DroppingRawConn:
        def __init__(self, inner: Any):
            self._inner = inner

        def __getattr__(self, item: str) -> Any:
            return getattr(self._inner, item)

        async def copy_records_to_table(self, *args: Any, **kwargs: Any) -> Any:
            nonlocal drop_once
            res = await self._inner.copy_records_to_table(*args, **kwargs)
            if drop_once:
                drop_once = False
                raise asyncpg.ConnectionDoesNotExistError("WinError 64 simulated mid-table drop")
            return res

    async def wrapped_raw(pg_conn: Any) -> Any:
        raw = await original_get_raw(pg_conn)
        return _DroppingRawConn(raw)

    replicator._get_raw_asyncpg_conn = wrapped_raw  # type: ignore[method-assign]
    res_bd = await replicator.replicate_table(fake_mdb, bill_detail, is_mdbtools=False)

    assert reset_calls == 1
    assert res_bd.inserted == 3
    assert scheduler_state.degraded is True
    scheduler_state.degraded = False
    scheduler_state.degraded_reason = None

    async with pg_engine.connect() as conn:
        bm_cnt = (await conn.execute(text('SELECT COUNT(*) FROM public."BILL_MASTER"'))).scalar()
        bd_cnt = (await conn.execute(text('SELECT COUNT(*) FROM public."Bill_Detail"'))).scalar()
    assert bm_cnt == 2
    assert bd_cnt == 3


@pytest.mark.asyncio
async def test_lock_contention_does_not_escalate_and_keeps_health_degraded(tmp_path):
    """Verify advisory lock contention avoids failure escalation and reports DEGRADED health."""
    from src.mdb_sync.core.fencing import LeaseConflictError
    from src.mdb_sync.utils.health import _handle_http_request

    fencing = MagicMock()
    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(tmp_path / "Billing.mdb"),
        failure_backoff_base_seconds=15.0,
        failure_backoff_max_seconds=300.0,
        lock_contention_poll_seconds=5.0,
        checkpoint_path=str(tmp_path / "checkpoint.json"),
    )

    waited: list[float] = []

    async def busy_lock_run_once(force: bool = False, *, include_heavy: bool | None = None):
        raise LeaseConflictError("Another worker holds advisory lock")

    async def fake_wait_or_stop(timeout: float) -> bool:
        waited.append(timeout)
        if len(waited) >= 5:
            scheduler._stop_event.set()
            return True
        return False

    scheduler.run_once = busy_lock_run_once  # type: ignore[method-assign]
    scheduler._wait_or_stop = fake_wait_or_stop  # type: ignore[method-assign]

    with patch("src.mdb_sync.scheduler.sync_scheduler.postgres_breaker.is_available", return_value=True):
        await scheduler.start()

    # Must sleep fixed 5.0s every time, never escalating to 15/30/60/120/240s, and never bump failures
    assert waited == [5.0, 5.0, 5.0, 5.0, 5.0]
    assert scheduler_state.consecutive_failures == 0
    assert scheduler_state.last_cycle_status == "LEASE_CONFLICT"
    assert scheduler_state.degraded is True

    # Health stays up (HTTP 200, status="DEGRADED") while readiness returns 503 during degraded outage
    with patch("src.mdb_sync.utils.health.check_postgres", AsyncMock(return_value=False)), \
         patch("src.mdb_sync.utils.health.check_mdb", return_value=(True, "OK")), \
         patch("src.mdb_sync.utils.health.check_control_plane", AsyncMock(return_value=(False, "Outage"))), \
         patch.object(scheduler_state, "thread", MagicMock(is_alive=MagicMock(return_value=True))), \
         patch.object(scheduler_state, "fencing_ok", True):
        status_code, _, body = await _handle_http_request("/health")
        ready_code, _, ready_body = await _handle_http_request("/readiness")

    payload = json.loads(body.decode("utf-8"))
    assert status_code == 200
    assert payload["status"] == "DEGRADED"
    assert payload["degraded"] is True
    assert ready_code == 503
    assert json.loads(ready_body.decode("utf-8"))["ready"] is False

    scheduler_state.degraded = False
    scheduler_state.degraded_reason = None
    scheduler_state.last_error = None
    scheduler_state.task = None


@pytest.mark.asyncio
async def test_atomic_checkpoint_restart_resumes_drifted_tables_only(pg_test_db, tmp_path):
    """Verify atomic checkpoint resume reconciles only drifted/uncommitted tables and caches schema."""
    from src.mdb_sync.core.replicator import atomic_write_json

    pg_engine, _ = pg_test_db
    mdb_file = tmp_path / "Billing.mdb"
    _touch_mdb_file(str(mdb_file), b"ckpt-v1")
    identity_file = tmp_path / "identity.json"
    ckpt_file = tmp_path / "checkpoint.json"
    fake_mdb = _build_sample_mdb()

    fencing = NodeFencingManager(pg_engine, str(identity_file), "node-ckpt", lease_ttl_seconds=60)
    sched1 = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: fake_mdb,
        checkpoint_path=str(ckpt_file),
        heavy_table_interval_seconds=0.05,
        snapshot_dir=str(tmp_path / "snaps"),
    )

    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        res1 = await sched1.run_once(force=True)
        # Hot table BILL_MASTER runs before heavy table Bill_Detail
        assert res1[0].table == "BILL_MASTER"
        assert res1[-1].table == "Bill_Detail"
        # Mutate stat and verify include_heavy=False skips heavy Bill_Detail while running hot tables
        _touch_mdb_file(str(mdb_file), b"ckpt-v2")
        res_hot = await sched1.run_once(force=False, include_heavy=False)
        assert "Bill_Detail" not in [r.table for r in res_hot]
        assert "BILL_MASTER" in [r.table for r in res_hot]

        # Wait past heavy_table_interval_seconds; deferred heavy_due catches up automatically
        await asyncio.sleep(0.06)
        res_full = await sched1.run_once(force=False, include_heavy=True)
        assert "Bill_Detail" in [r.table for r in res_full]

        # Re-run on unchanged stat with reconcile: ensure_pg_schema is cached & skipped
        with patch("src.mdb_sync.scheduler.sync_scheduler.ensure_pg_schema", new_callable=AsyncMock) as mock_schema:
            sched1._last_sync_monotonic = 0.0
            await sched1.run_once(force=False)
            assert mock_schema.call_count == 0

    # Simulate crash mid-cycle: BILL_MASTER & Composite_Items committed, Bill_Detail drifted/uncommitted
    ckpt_data = json.loads(ckpt_file.read_text(encoding="utf-8"))
    ckpt_data["in_progress"] = True
    ckpt_data["last_committed_table"] = "Composite_Items"
    ckpt_data["committed_tables"].pop("Bill_Detail", None)
    atomic_write_json(str(ckpt_file), ckpt_data)

    async with pg_engine.begin() as conn:
        await conn.execute(
            text("UPDATE _mdb_rep.table_state SET status = 'FAILED' WHERE table_name = 'Bill_Detail'")
        )

    sched2 = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_driver="{Microsoft Access Driver (*.mdb, *.accdb)}",
        mdb_conn_factory=lambda _snap: fake_mdb,
        checkpoint_path=str(ckpt_file),
        snapshot_dir=str(tmp_path / "snaps"),
    )
    with patch("src.mdb_sync.scheduler.sync_scheduler.get_engine", return_value=pg_engine):
        resumed = await sched2.run_once(force=False)

    assert [r.table for r in resumed] == ["Bill_Detail"]
    final_ckpt = json.loads(ckpt_file.read_text(encoding="utf-8"))
    assert final_ckpt["in_progress"] is False
    assert "Bill_Detail" in final_ckpt["committed_tables"]


def test_error_classification_and_log_deduplication():
    """Verify Azure/ODBC/lock error classification and log deduplication with tracebacks on transition/exhaustion."""
    import socket
    from typing import Any

    import asyncpg

    from src.mdb_sync.core.fencing import LeaseConflictError
    from src.mdb_sync.utils.errors import DeduplicatedErrorLogger, ErrorKind, classify_error

    win64 = OSError("The specified network name is no longer available")
    win64.winerror = 64  # type: ignore[attr-defined]
    win121 = OSError("The semaphore timeout period has expired")
    win121.winerror = 121  # type: ignore[attr-defined]

    assert classify_error(win64) == ErrorKind.TRANSIENT_SINK
    assert classify_error(win121) == ErrorKind.TRANSIENT_SINK
    assert classify_error(socket.gaierror("getaddrinfo failed")) == ErrorKind.TRANSIENT_SINK
    assert classify_error(asyncpg.ConnectionDoesNotExistError("closed")) == ErrorKind.TRANSIENT_SINK
    assert classify_error(TimeoutError("timed out")) == ErrorKind.TRANSIENT_SINK
    assert classify_error(LeaseConflictError("busy")) == ErrorKind.LOCK_CONTENTION
    assert classify_error(pyodbc.Error("HY000", "odbc")) == ErrorKind.MDB_ODBC

    logged: list[dict[str, Any]] = []

    class _FakeLog:
        def error(self, event: str, **kwargs: Any) -> None:
            logged.append({"level": "error", "event": event, **kwargs})

        def warning(self, event: str, **kwargs: Any) -> None:
            logged.append({"level": "warning", "event": event, **kwargs})

        def info(self, event: str, **kwargs: Any) -> None:
            logged.append({"level": "info", "event": event, **kwargs})

    fake_log = _FakeLog()
    dedup = DeduplicatedErrorLogger(cooldown_seconds=60.0)

    # First occurrence (transition): logged with exc_info
    assert dedup.log_error(fake_log, key="sink:Win64", event="drop", exc=win64, now=100.0) is True
    assert "exc_info" in logged[-1]

    # Repeated within cooldown: suppressed
    assert dedup.log_error(fake_log, key="sink:Win64", event="drop", exc=win64, now=110.0) is False
    assert dedup.log_error(fake_log, key="sink:Win64", event="drop", exc=win64, now=120.0) is False
    assert len(logged) == 1

    # After cooldown expires: summary emitted WITH suppressed_repeats=2 and WITHOUT exc_info
    assert dedup.log_error(fake_log, key="sink:Win64", event="drop", exc=win64, now=165.0) is True
    assert logged[-1]["suppressed_repeats"] == 2
    assert "exc_info" not in logged[-1]

    # Exhaustion emits immediately WITH exc_info
    assert dedup.log_error(fake_log, key="sink:Win64", event="exhausted", exc=win64, exhausted=True, now=166.0) is True
    assert "exc_info" in logged[-1]

    # Recovery logs summary cleanly
    dedup.clear_state(fake_log, recovery_event="recovered")
    assert logged[-1]["event"] == "recovered"




