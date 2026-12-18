import asyncio
from datetime import datetime, timezone
import json
import os
import threading
import time
from typing import Any

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import select, text

from src.mdb_sync.config import settings
from src.mdb_sync.infrastructure.postgres.database import get_engine
from src.mdb_sync.logging_config import get_logger
from src.mdb_sync.utils.metrics import (
    REPLICATOR_LAST_SYNC_LAG_SECONDS,
    update_pool_metrics,
)

logger = get_logger(__name__)

_REASON_PHRASES = {
    200: "OK",
    404: "Not Found",
    500: "Internal Server Error",
    503: "Service Unavailable",
}


class SchedulerState:
    last_cycle_completed_at: datetime | None = None
    last_cycle_monotonic: float | None = None
    last_cycle_status: str = "UNKNOWN"
    fencing_ok: bool = False
    degraded: bool = False
    degraded_reason: str | None = None
    tables_synced: int = 0
    consecutive_failures: int = 0
    last_error: str | None = None
    thread: threading.Thread | None = None
    task: asyncio.Task[Any] | None = None


scheduler_state = SchedulerState()


async def check_postgres() -> bool:
    try:
        async with get_engine().connect() as conn:
            await conn.execute(select(1))
        return True
    except Exception:
        return False


def check_mdb() -> tuple[bool, str]:
    path = settings.MDB_PATH
    if not os.path.exists(path):
        return False, "File does not exist"
    if not os.access(path, os.R_OK):
        return False, "File is not readable"
    try:
        if os.path.getsize(path) == 0:
            return False, "File is empty"
        return True, "OK"
    except Exception as e:
        return False, f"Error: {e}"


async def check_control_plane() -> tuple[bool, str]:
    try:
        async with get_engine().connect() as conn:
            count = (await conn.execute(text("SELECT COUNT(*) FROM _mdb_rep.table_state"))).scalar()
        return True, f"{count} tracked tables"
    except Exception as e:
        return False, f"Error: {e}"


def _is_scheduler_running() -> bool:
    task_alive = scheduler_state.task is not None and not scheduler_state.task.done()
    thread_alive = scheduler_state.thread is not None and scheduler_state.thread.is_alive()
    return task_alive or thread_alive


async def perform_health_checks() -> tuple[bool, dict]:
    pg_ok = await check_postgres()
    mdb_ok, mdb_msg = check_mdb()
    cp_ok, cp_msg = await check_control_plane()
    sched_ok = _is_scheduler_running()
    failures_ok = scheduler_state.consecutive_failures < settings.HEALTH_MAX_CONSECUTIVE_FAILURES
    is_down = not (sched_ok and scheduler_state.fencing_ok and failures_ok)
    is_degraded = (not is_down) and (
        scheduler_state.degraded
        or not pg_ok
        or not cp_ok
        or not mdb_ok
        or scheduler_state.consecutive_failures > 0
    )
    overall_status = "DOWN" if is_down else ("DEGRADED" if is_degraded else "UP")
    is_healthy = pg_ok and mdb_ok and sched_ok and scheduler_state.fencing_ok and failures_ok

    status_data = {
        "status": overall_status,
        "degraded": is_degraded,
        "degraded_reason": scheduler_state.degraded_reason if is_degraded else None,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "components": {
            "postgres": "UP" if pg_ok else "DOWN",
            "fencing": "OK" if scheduler_state.fencing_ok else "FAILED",
            "mdb": {"status": "UP" if mdb_ok else "DOWN", "message": mdb_msg},
            "control_plane": {"status": "UP" if cp_ok else "DOWN", "message": cp_msg},
            "scheduler": {
                "status": overall_status,
                "degraded": is_degraded,
                "degraded_reason": scheduler_state.degraded_reason if is_degraded else None,
                "last_cycle_completed_at": (
                    scheduler_state.last_cycle_completed_at.isoformat()
                    if scheduler_state.last_cycle_completed_at
                    else None
                ),
                "last_cycle_status": scheduler_state.last_cycle_status,
                "tables_synced": scheduler_state.tables_synced,
                "consecutive_failures": scheduler_state.consecutive_failures,
                "last_error": scheduler_state.last_error,
            },
        },
    }
    return is_healthy, status_data


async def _handle_http_request(path: str) -> tuple[int, str, bytes]:
    update_pool_metrics()
    if scheduler_state.last_cycle_monotonic is not None:
        REPLICATOR_LAST_SYNC_LAG_SECONDS.set(
            max(0.0, time.monotonic() - scheduler_state.last_cycle_monotonic)
        )

    if path == "/metrics":
        return 200, CONTENT_TYPE_LATEST, generate_latest()

    if path == "/health":
        is_healthy, status_data = await perform_health_checks()
        http_code = 200 if status_data["status"] in ("UP", "DEGRADED") else 500
        return http_code, "application/json", json.dumps(status_data).encode("utf-8")

    if path == "/readiness":
        pg_ok = await check_postgres()
        mdb_ok, _ = check_mdb()
        failures_ok = scheduler_state.consecutive_failures < settings.HEALTH_MAX_CONSECUTIVE_FAILURES
        is_ready = (
            pg_ok
            and mdb_ok
            and scheduler_state.fencing_ok
            and failures_ok
            and not scheduler_state.degraded
        )
        payload = {
            "ready": is_ready,
            "degraded": scheduler_state.degraded,
            "postgres": "UP" if pg_ok else "DOWN",
            "mdb": "UP" if mdb_ok else "DOWN",
            "fencing": "OK" if scheduler_state.fencing_ok else "FAILED",
            "consecutive_failures": scheduler_state.consecutive_failures,
        }
        return (200 if is_ready else 503), "application/json", json.dumps(payload).encode("utf-8")

    if path == "/liveness":
        sched_alive = _is_scheduler_running()
        payload = {
            "live": sched_alive,
            "scheduler_alive": sched_alive,
        }
        return (200 if sched_alive else 500), "application/json", json.dumps(payload).encode("utf-8")

    return 404, "text/plain", b""


async def _serve_http_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        raw_req = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
    except Exception:
        try:
            raw_req = await asyncio.wait_for(reader.read(4096), timeout=1.0)
        except Exception:
            writer.close()
            return

    try:
        first_line = raw_req.decode("utf-8", errors="ignore").splitlines()[0] if raw_req else ""
        parts = first_line.split()
        raw_path = parts[1] if len(parts) >= 2 else "/"
        path = raw_path.split("?", 1)[0]

        status_code, content_type, body = await _handle_http_request(path)
        reason = _REASON_PHRASES.get(status_code, "OK")
        headers = (
            f"HTTP/1.1 {status_code} {reason}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("ascii")
        writer.write(headers + body)
        await writer.drain()
    except Exception:
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def start_health_server() -> asyncio.AbstractServer:
    host = settings.HEALTH_HOST
    port = settings.HEALTH_PORT
    server = await asyncio.start_server(_serve_http_client, host, port)
    logger.info("Starting Async Health and Metrics HTTP Server", host=host, port=port)
    return server
