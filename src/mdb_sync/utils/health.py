import json
import os
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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


class SchedulerState:
    last_cycle_completed_at: datetime | None = None
    last_cycle_monotonic: float | None = None
    last_cycle_status: str = "UNKNOWN"
    fencing_ok: bool = False
    tables_synced: int = 0
    consecutive_failures: int = 0
    last_error: str | None = None
    thread: threading.Thread | None = None


scheduler_state = SchedulerState()


def check_postgres() -> bool:
    try:
        with get_engine().connect() as conn:
            conn.execute(select(1))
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


def check_control_plane() -> tuple[bool, str]:
    try:
        with get_engine().connect() as conn:
            count = conn.execute(text("SELECT COUNT(*) FROM _mdb_rep.table_state")).scalar()
        return True, f"{count} tracked tables"
    except Exception as e:
        return False, f"Error: {e}"


def perform_health_checks() -> tuple[bool, dict]:
    pg_ok = check_postgres()
    mdb_ok, mdb_msg = check_mdb()
    cp_ok, cp_msg = check_control_plane()
    sched_ok = scheduler_state.thread is not None and scheduler_state.thread.is_alive()
    failures_ok = scheduler_state.consecutive_failures < settings.HEALTH_MAX_CONSECUTIVE_FAILURES

    is_healthy = pg_ok and mdb_ok and sched_ok and scheduler_state.fencing_ok and failures_ok

    status_data = {
        "status": "UP" if is_healthy else "DOWN",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "components": {
            "postgres": "UP" if pg_ok else "DOWN",
            "fencing": "OK" if scheduler_state.fencing_ok else "FAILED",
            "mdb": {"status": "UP" if mdb_ok else "DOWN", "message": mdb_msg},
            "control_plane": {"status": "UP" if cp_ok else "DOWN", "message": cp_msg},
            "scheduler": {
                "status": "UP" if (sched_ok and failures_ok) else "DOWN",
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


class HealthAndMetricsHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        update_pool_metrics()
        if scheduler_state.last_cycle_monotonic is not None:
            REPLICATOR_LAST_SYNC_LAG_SECONDS.set(
                max(0.0, time.monotonic() - scheduler_state.last_cycle_monotonic)
            )

        if self.path == "/metrics":
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.end_headers()
            self.wfile.write(generate_latest())

        elif self.path == "/health":
            is_healthy, status_data = perform_health_checks()
            self.send_response(200 if is_healthy else 500)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(status_data).encode("utf-8"))

        elif self.path == "/readiness":
            pg_ok = check_postgres()
            mdb_ok, _ = check_mdb()
            failures_ok = scheduler_state.consecutive_failures < settings.HEALTH_MAX_CONSECUTIVE_FAILURES
            is_ready = pg_ok and mdb_ok and scheduler_state.fencing_ok and failures_ok
            self.send_response(200 if is_ready else 503)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(
                json.dumps(
                    {
                        "ready": is_ready,
                        "postgres": "UP" if pg_ok else "DOWN",
                        "mdb": "UP" if mdb_ok else "DOWN",
                        "fencing": "OK" if scheduler_state.fencing_ok else "FAILED",
                        "consecutive_failures": scheduler_state.consecutive_failures,
                    }
                ).encode("utf-8")
            )

        elif self.path == "/liveness":
            sched_alive = scheduler_state.thread is not None and scheduler_state.thread.is_alive()
            self.send_response(200 if sched_alive else 500)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(
                json.dumps(
                    {
                        "live": sched_alive,
                        "scheduler_thread_alive": sched_alive,
                    }
                ).encode("utf-8")
            )

        else:
            self.send_response(404)
            self.end_headers()


def start_health_server() -> ThreadingHTTPServer:
    host = settings.HEALTH_HOST
    port = settings.HEALTH_PORT
    server = ThreadingHTTPServer((host, port), HealthAndMetricsHandler)
    server.daemon_threads = True
    logger.info("Starting Health and Metrics HTTP Server", host=host, port=port)

    t = threading.Thread(target=server.serve_forever, daemon=True, name="HealthMetricsServer")
    t.start()
    return server
