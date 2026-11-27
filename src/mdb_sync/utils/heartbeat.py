import urllib.request
from src.mdb_sync.config import settings
from src.mdb_sync.logging_config import get_logger

logger = get_logger(__name__)


def get_heartbeat_url(base_url: str | None = None) -> str | None:
    """Build the full heartbeat health endpoint URL, or return None if unconfigured."""
    raw_base = settings.HEARTBEAT_BASE_URL if base_url is None else base_url
    cleaned = raw_base.strip().rstrip("/")
    if not cleaned:
        return None

    endpoint = settings.HEARTBEAT_ENDPOINT.strip()
    if not endpoint.startswith("/"):
        endpoint = f"/{endpoint}"
    return f"{cleaned}{endpoint}"


def send_heartbeat(base_url: str | None = None) -> bool:
    """
    Send a GET request to the target backend's /api/v1/health endpoint.
    Never raises exceptions so the sync scheduler remains resilient.
    """
    url = get_heartbeat_url(base_url)
    if not url:
        logger.debug("Heartbeat skipped: HEARTBEAT_BASE_URL is not configured")
        return False

    req = urllib.request.Request(
        url,
        method="GET",
        headers={"User-Agent": "mdb-sync-heartbeat/1.0"},
    )
    try:
        with urllib.request.urlopen(req, timeout=settings.HEARTBEAT_TIMEOUT_SECONDS) as response:
            status = response.status
            if 200 <= status < 300:
                logger.info("Heartbeat sent", url=url, status=status)
                return True
            logger.warning("Heartbeat returned non-2xx status", url=url, status=status)
            return False
    except Exception as e:
        logger.warning("Heartbeat request failed", url=url, error=str(e))
        return False
