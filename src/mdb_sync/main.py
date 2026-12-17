import asyncio
import signal
import sys

from src.mdb_sync.config import settings
from src.mdb_sync.core.fencing import EX_CONFIG, FencingViolationError
from src.mdb_sync.core.instance_lock import SingleInstanceError, SingleInstanceLock
from src.mdb_sync.infrastructure.postgres.database import dispose_engine, init_db
from src.mdb_sync.logging_config import configure_logging, get_logger
from src.mdb_sync.scheduler.sync_scheduler import SyncScheduler
from src.mdb_sync.utils.health import start_health_server

logger = get_logger(__name__)


async def async_main() -> None:
    configure_logging()
    logger.info("Initializing Async MDB Pure Mirror Replicator")

    instance_lock = SingleInstanceLock(settings.INSTANCE_LOCK_PATH)
    try:
        instance_lock.acquire()
    except SingleInstanceError as exc:
        logger.critical("Single-instance lock held by another process; exiting", error=str(exc))
        sys.exit(EX_CONFIG)

    scheduler = SyncScheduler()
    health_server: asyncio.AbstractServer | None = None

    def _handle_shutdown(signum, frame):
        logger.info("Shutdown signal received", signum=signum)
        scheduler.stop(signum, frame)

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    try:
        health_server = await start_health_server()
        await init_db()
        await scheduler.start()
    except FencingViolationError as exc:
        logger.critical("Cross-node fencing violation; exiting with EX_CONFIG (78)", error=str(exc))
        sys.exit(EX_CONFIG)
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("Shutting down...")
        scheduler.stop()
    except Exception:
        logger.exception("Application crashed")
        scheduler.stop()
        sys.exit(1)
    finally:
        if health_server is not None:
            health_server.close()
            try:
                await health_server.wait_closed()
            except Exception:
                pass
        try:
            await dispose_engine()
        except Exception as exc:
            logger.error("Error disposing async database engine on shutdown", error=str(exc))
        instance_lock.release()


def main() -> None:
    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
