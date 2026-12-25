import errno
import socket
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
import pytest

from src.mdb_sync.core.fencing import NodeFencingManager
from src.mdb_sync.infrastructure.postgres import database
from src.mdb_sync.infrastructure.postgres.database import (
    SinkConnectionError,
    is_connect_stage_error,
    verify_connection,
    wrap_connect_error,
)
from src.mdb_sync.scheduler import sync_scheduler as scheduler_mod
from src.mdb_sync.scheduler.sync_scheduler import SyncScheduler
from src.mdb_sync.utils.errors import ErrorKind, classify_error
from src.mdb_sync.utils.health import scheduler_state


class _FailingConnectCtx:
    def __init__(self, exc: BaseException):
        self._exc = exc

    async def __aenter__(self):
        raise self._exc

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FailingExecuteConn:
    def __init__(self, exc: BaseException):
        self._exc = exc

    async def execute(self, *_args, **_kwargs):
        raise self._exc

    async def rollback(self):
        pass

    async def commit(self):
        pass


class _FailingExecuteCtx:
    def __init__(self, exc: BaseException):
        self._conn = _FailingExecuteConn(exc)

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


def _make_fake_engine(connect_side_effect, host="vgis-prod-db.postgres.database.azure.com", port=5432):
    eng = MagicMock()
    eng.url = SimpleNamespace(host=host, port=port)
    eng.connect = MagicMock(side_effect=connect_side_effect)
    return eng


@pytest.mark.parametrize(
    "exc,expected_type",
    [
        (TimeoutError("sock_connect timed out"), "TimeoutError"),
        (OSError(errno.ENETUNREACH, "Network is unreachable"), "OSError"),
        (socket.gaierror("Name or service not known"), "gaierror"),
        (ConnectionRefusedError("Connection refused"), "ConnectionRefusedError"),
        (asyncpg.ConnectionDoesNotExistError("connection closed"), "ConnectionDoesNotExistError"),
    ],
)
def test_wrap_connect_error_extracts_endpoint_and_type(exc, expected_type):
    eng = _make_fake_engine(lambda: _FailingConnectCtx(exc))
    assert is_connect_stage_error(exc) is True
    wrapped = wrap_connect_error(exc, eng)
    assert isinstance(wrapped, SinkConnectionError)
    assert wrapped.host == "vgis-prod-db.postgres.database.azure.com"
    assert wrapped.port == 5432
    assert wrapped.error_type == expected_type
    assert wrapped.cause is exc
    assert classify_error(wrapped) == ErrorKind.TRANSIENT_SINK


@pytest.mark.asyncio
async def test_verify_connection_wraps_connect_timeout_but_not_query_timeout():
    connect_timeout_eng = _make_fake_engine(lambda: _FailingConnectCtx(TimeoutError("sock_connect")))
    with patch.object(database, "get_engine", return_value=connect_timeout_eng):
        with pytest.raises(SinkConnectionError) as exc_info:
            await verify_connection(timeout=1.0)
    assert exc_info.value.host == "vgis-prod-db.postgres.database.azure.com"
    assert exc_info.value.port == 5432
    assert exc_info.value.error_type == "TimeoutError"

    query_timeout_eng = _make_fake_engine(lambda: _FailingExecuteCtx(TimeoutError("SELECT 1 timed out")))
    with patch.object(database, "get_engine", return_value=query_timeout_eng):
        with pytest.raises(TimeoutError):
            await verify_connection(timeout=1.0)


@pytest.mark.asyncio
async def test_fencing_verify_or_bootstrap_wraps_connect_timeout_only(tmp_path):
    mdb_file = tmp_path / "Billing.mdb"
    mdb_file.write_bytes(b"data")
    identity_file = tmp_path / "identity.json"

    connect_eng = _make_fake_engine(lambda: _FailingConnectCtx(TimeoutError("sock_connect")))
    mgr = NodeFencingManager(engine=connect_eng, identity_path=str(identity_file), node_label="win-node")
    with pytest.raises(SinkConnectionError) as exc_info:
        await mgr.verify_or_bootstrap(str(mdb_file))
    assert exc_info.value.host == "vgis-prod-db.postgres.database.azure.com"
    assert exc_info.value.port == 5432
    assert exc_info.value.error_type == "TimeoutError"

    query_eng = _make_fake_engine(lambda: _FailingExecuteCtx(TimeoutError("query timed out")))
    mgr_q = NodeFencingManager(engine=query_eng, identity_path=str(identity_file), node_label="win-node")
    with pytest.raises(TimeoutError):
        await mgr_q.verify_or_bootstrap(str(mdb_file))


@pytest.mark.asyncio
async def test_scheduler_handles_sink_unreachable_without_spam_or_pool_reset(tmp_path):
    mdb_file = tmp_path / "Billing.mdb"
    mdb_file.write_bytes(b"mdb")
    identity_file = tmp_path / "identity.json"

    fencing = MagicMock()
    fencing.identity_path = str(identity_file)
    fencing.engine = None

    calls = 0

    async def fail_six_times_then_recover(force=False, include_heavy=None):
        nonlocal calls
        calls += 1
        if calls <= 6:
            raise SinkConnectionError(
                "Failed to connect to PostgreSQL at vgis-prod-db.postgres.database.azure.com:5432 (TimeoutError)",
                host="vgis-prod-db.postgres.database.azure.com",
                port=5432,
                error_type="TimeoutError",
                cause=TimeoutError("sock_connect"),
            )
        scheduler.stop()
        scheduler_state.last_cycle_status = "SUCCESS"
        return []

    scheduler = SyncScheduler(
        fencing_manager=fencing,
        mdb_path=str(mdb_file),
        checkpoint_path=str(tmp_path / "checkpoint.json"),
        failure_backoff_base_seconds=0.001,
        failure_backoff_max_seconds=0.005,
    )
    scheduler.run_once = fail_six_times_then_recover  # type: ignore[method-assign]
    scheduler._reset_sink_pool_and_probe = AsyncMock()  # type: ignore[method-assign]

    warnings: list[tuple[str, dict]] = []
    infos: list[tuple[str, dict]] = []
    errors: list[tuple[str, dict]] = []

    class _FakeLogger:
        def info(self, event, **kwargs):
            infos.append((event, kwargs))

        def warning(self, event, **kwargs):
            warnings.append((event, kwargs))

        def error(self, event, **kwargs):
            errors.append((event, kwargs))

        def debug(self, event, **kwargs):
            pass

    observed_statuses: list[str] = []
    orig_wait = scheduler._wait_or_stop

    async def record_status_wait(timeout):
        observed_statuses.append(scheduler_state.last_cycle_status)
        return await orig_wait(0.0)

    scheduler._wait_or_stop = record_status_wait  # type: ignore[method-assign]

    mock_verify = AsyncMock()
    with (
        patch.object(scheduler_mod, "logger", _FakeLogger()),
        patch.object(scheduler_mod, "verify_connection", mock_verify),
    ):
        await scheduler.start()

    # No redundant probe or pool reset was performed
    scheduler._reset_sink_pool_and_probe.assert_not_awaited()
    mock_verify.assert_not_awaited()

    # No ERROR logs or full tracebacks emitted
    assert errors == []
    assert all("exc_info" not in kw for _, kw in warnings)

    # Misleading query-timeout message must not appear
    assert all("command/query timeout" not in evt for evt, _ in warnings)

    # Only 2 warnings for 6 failures: transition (attempt 1) + heartbeat (attempt 5)
    assert len(warnings) == 2
    first_evt, first_kw = warnings[0]
    assert "sink unreachable" in first_evt.lower()
    assert first_kw["host"] == "vgis-prod-db.postgres.database.azure.com"
    assert first_kw["port"] == 5432
    assert first_kw["error_type"] == "TimeoutError"
    assert "next_retry_seconds" in first_kw

    hb_evt, hb_kw = warnings[1]
    assert "still unreachable" in hb_evt.lower()
    assert hb_kw["consecutive_failures"] == 5
    assert hb_kw["suppressed_repeats"] == 3
    assert "outage_duration_seconds" in hb_kw

    # Health state reported sink_unreachable during outage
    assert observed_statuses == ["sink_unreachable"] * 6

    # Recovery INFO log emitted once with failure_count and outage_duration_seconds
    recovery_logs = [(evt, kw) for evt, kw in infos if "restored" in evt.lower()]
    assert len(recovery_logs) == 1
    assert recovery_logs[0][1]["failure_count"] == 6
    assert "outage_duration_seconds" in recovery_logs[0][1]

    # Final state is clean
    assert scheduler_state.degraded is False
    assert scheduler_state.consecutive_failures == 0
    assert scheduler_state.last_cycle_status == "SUCCESS"
