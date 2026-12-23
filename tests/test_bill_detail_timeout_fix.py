from typing import Any
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest

from src.mdb_sync.core.introspector import ColumnSchema, TableSchema
from src.mdb_sync.core.replicator import PureMirrorReplicator, TableSyncResult
from src.mdb_sync.scheduler.sync_scheduler import SyncScheduler
from src.mdb_sync.utils.errors import (
    ErrorKind,
    classify_error,
    is_connection_drop_error,
    is_timeout_error,
    should_reset_pool_on_error,
)
from src.mdb_sync.utils.health import scheduler_state


def test_timeout_vs_connection_drop_pool_reset_classification():
    timeout_exc = TimeoutError("copy_in timed out after 60s")
    query_canceled = asyncpg.QueryCanceledError("canceling statement due to statement timeout")
    conn_drop = asyncpg.ConnectionDoesNotExistError("connection was closed")
    win64 = OSError("The specified network name is no longer available")
    win64.winerror = 64  # type: ignore[attr-defined]

    # Backward compatibility: classify_error still categorizes all of these as TRANSIENT_SINK
    assert classify_error(timeout_exc) == ErrorKind.TRANSIENT_SINK
    assert classify_error(query_canceled) == ErrorKind.TRANSIENT_SINK
    assert classify_error(conn_drop) == ErrorKind.TRANSIENT_SINK
    assert classify_error(win64) == ErrorKind.TRANSIENT_SINK

    # Pool reset decision distinguishes timeouts from real connection drops
    assert is_timeout_error(timeout_exc) is True
    assert is_connection_drop_error(timeout_exc) is False
    assert should_reset_pool_on_error(timeout_exc) is False

    assert is_timeout_error(query_canceled) is True
    assert should_reset_pool_on_error(query_canceled) is False

    assert is_timeout_error(conn_drop) is False
    assert is_connection_drop_error(conn_drop) is True
    assert should_reset_pool_on_error(conn_drop) is True

    assert is_timeout_error(win64) is False
    assert is_connection_drop_error(win64) is True
    assert should_reset_pool_on_error(win64) is True


@pytest.mark.asyncio
async def test_copy_records_chunked_splits_batches_and_passes_timeout():
    calls: list[dict[str, Any]] = []

    class _FakeRawConn:
        async def copy_records_to_table(self, table_name: str, **kwargs: Any) -> None:
            calls.append({"table_name": table_name, **kwargs})

    replicator = PureMirrorReplicator(
        engine=MagicMock(),
        copy_batch_size=5000,
        copy_timeout_seconds=120.0,
    )
    rows = [(i, f"item-{i}") for i in range(12500)]
    await replicator._copy_records_chunked(
        _FakeRawConn(),
        "Bill_Detail",
        rows,
        ["Bill_ID", "Item_Name"],
        schema_name="public",
    )

    assert len(calls) == 3
    assert [len(c["records"]) for c in calls] == [5000, 5000, 2500]
    assert all(c["table_name"] == "Bill_Detail" for c in calls)
    assert all(c["schema_name"] == "public" for c in calls)
    assert all(c["timeout"] == 120.0 for c in calls)


@pytest.mark.asyncio
async def test_run_sink_step_skips_pool_reset_and_caps_retries_on_timeout():
    reset_calls = 0

    async def fake_reset() -> None:
        nonlocal reset_calls
        reset_calls += 1

    replicator = PureMirrorReplicator(
        engine=MagicMock(),
        on_transient_sink_error=fake_reset,
        retry_backoffs=(0.001, 0.001, 0.001, 0.001),
        timeout_retries=1,
    )

    attempts = 0

    async def always_timeout() -> None:
        nonlocal attempts
        attempts += 1
        raise TimeoutError("copy_in timed out")

    with pytest.raises(TimeoutError):
        await replicator._run_sink_step_with_retry("Bill_Detail", "commit_multiset", always_timeout)

    # Must NOT tear down the global pool on a table-scoped timeout, and caps attempts to 1 + timeout_retries = 2
    assert reset_calls == 0
    assert attempts == 2

    # Real connection drop STILL triggers pool reset
    drop_attempts = 0

    async def drop_then_ok() -> str:
        nonlocal drop_attempts
        drop_attempts += 1
        if drop_attempts == 1:
            raise asyncpg.ConnectionDoesNotExistError("connection was closed")
        return "ok"

    result = await replicator._run_sink_step_with_retry("BILL_MASTER", "commit_diff", drop_then_ok)
    assert result == "ok"
    assert reset_calls == 1
    assert drop_attempts == 2

    scheduler_state.degraded = False
    scheduler_state.degraded_reason = None


@pytest.mark.asyncio
async def test_replicate_all_isolates_table_timeout_with_backoff(tmp_path):
    bill_master = TableSchema(
        name="BILL_MASTER",
        columns=[ColumnSchema("Bill_ID", "LONG", "BIGINT", False, 1)],
        pk_columns=["Bill_ID"],
    )
    bill_detail = TableSchema(
        name="Bill_Detail",
        columns=[ColumnSchema("Bill_ID", "LONG", "BIGINT", True, 1)],
        pk_columns=[],
    )

    scheduler = SyncScheduler(
        fencing_manager=MagicMock(),
        mdb_path=str(tmp_path / "Billing.mdb"),
        checkpoint_path=str(tmp_path / "checkpoint.json"),
    )

    replicator = PureMirrorReplicator(engine=MagicMock())

    async def fake_replicate_table(mdb_conn: Any, table: TableSchema, is_mdbtools: bool, stop_check: Any = None):
        if table.name == "Bill_Detail":
            raise TimeoutError("copy_in timed out")
        return TableSyncResult(
            table=table.name, inserted=1, updated=0, deleted=0, total_rows=10, duration_ms=5.0
        )

    replicator.replicate_table = fake_replicate_table  # type: ignore[method-assign]

    timed_out: list[str] = []

    def on_timeout(tbl: TableSchema, exc: Exception) -> None:
        timed_out.append(tbl.name)
        scheduler._record_table_timeout(tbl.name, exc)

    results = await replicator.replicate_all(
        mdb_conn=MagicMock(),
        catalog=[bill_detail, bill_master],
        skip_table_check=lambda tbl: scheduler._is_table_in_backoff(tbl.name),
        on_table_timeout=on_timeout,
    )

    # Bill_Detail timed out and entered cooldown; BILL_MASTER still succeeded in the same cycle
    assert timed_out == ["Bill_Detail"]
    assert [r.table for r in results] == ["BILL_MASTER"]
    assert scheduler._is_table_in_backoff("Bill_Detail") is True
    assert scheduler._is_table_in_backoff("BILL_MASTER") is False

    # Clearing on recovery removes cooldown
    scheduler._clear_table_backoff("Bill_Detail")
    assert scheduler._is_table_in_backoff("Bill_Detail") is False


@pytest.mark.asyncio
async def test_exec_with_timeout_passes_timeout_and_falls_back():
    calls: list[dict[str, Any]] = []

    class _RawWithTimeout:
        async def execute(self, query: str, *args: Any, timeout: float | None = None) -> str:
            calls.append({"query": query, "args": args, "timeout": timeout})
            return "DELETE 3"

    class _RawWithoutTimeout:
        async def execute(self, query: str, *args: Any) -> str:
            calls.append({"query": query, "args": args, "timeout": None})
            return "DELETE 1"

    replicator = PureMirrorReplicator(engine=MagicMock(), copy_timeout_seconds=120.0)
    res1 = await replicator._exec_with_timeout(_RawWithTimeout(), "ANALYZE _tmp_t")
    res2 = await replicator._exec_with_timeout(_RawWithoutTimeout(), "ANALYZE _tmp_s")

    assert res1 == "DELETE 3"
    assert res2 == "DELETE 1"
    assert calls[0]["timeout"] == 120.0
    assert calls[1]["timeout"] is None


@pytest.mark.asyncio
async def test_run_once_skips_odbc_when_only_deferred_table_is_in_cooldown(tmp_path):
    mdb_file = tmp_path / "Billing.mdb"
    mdb_file.write_bytes(b"mdb-stable")

    fencing = MagicMock()
    fencing.renew_lease = AsyncMock()
    odbc_calls = 0

    def fail_if_opened(_path: str) -> Any:
        nonlocal odbc_calls
        odbc_calls += 1
        raise AssertionError("MDB ODBC should not be opened while deferred table is in cooldown")

    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        mdb_conn_factory=fail_if_opened,
        checkpoint_path=str(tmp_path / "checkpoint.json"),
        heavy_table_interval_seconds=20.0,
        force_reconcile_seconds=60.0,
    )
    st = mdb_file.stat()
    scheduler._last_synced_stat = (st.st_size, st.st_mtime_ns)
    scheduler._last_sync_monotonic = 0.0  # force reconcile_due=True
    scheduler._last_heavy_sync_monotonic = 0.0  # force heavy_due=True
    scheduler._heavy_pending = True
    scheduler.checkpoint.data["in_progress"] = True
    scheduler.checkpoint.data["committed_tables"] = {"BILL_MASTER": {"row_count": 1}}
    scheduler_state.last_cycle_status = "DEGRADED"
    scheduler._record_table_timeout("Bill_Detail", TimeoutError("copy_in timed out"))

    res = await scheduler.run_once(force=False)
    assert res == []
    assert odbc_calls == 0
    fencing.renew_lease.assert_awaited_once()

