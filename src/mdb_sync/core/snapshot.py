from contextlib import contextmanager
import os
import shutil
import tempfile
import time
from typing import Iterator

from src.mdb_sync.logging_config import get_logger

logger = get_logger(__name__)


class SnapshotManager:
    """Manages fast file-stat change detection and atomic local .mdb shadow snapshots."""

    @staticmethod
    def get_file_stat(mdb_path: str) -> tuple[int, int]:
        st = os.stat(mdb_path)
        return (st.st_size, st.st_mtime_ns)

    @staticmethod
    def has_changed(
        mdb_path: str,
        last_stat: tuple[int, int] | None,
    ) -> tuple[bool, tuple[int, int]]:
        current_stat = SnapshotManager.get_file_stat(mdb_path)
        if last_stat is None:
            return True, current_stat
        return (current_stat != last_stat), current_stat

    @staticmethod
    @contextmanager
    def create_snapshot(
        mdb_path: str,
        snapshot_dir: str | None = None,
    ) -> Iterator[str]:
        """Copies the live .mdb file into an isolated temp snapshot to avoid .laccdb locks."""
        target_dir = snapshot_dir or tempfile.gettempdir()
        os.makedirs(target_dir, exist_ok=True)

        fd, tmp_copy = tempfile.mkstemp(prefix="mdb_rep_snap_", suffix=".mdb", dir=target_dir)
        os.close(fd)

        last_err: Exception | None = None
        for attempt in range(3):
            try:
                with open(mdb_path, "rb") as src, open(tmp_copy, "wb") as dst:
                    shutil.copyfileobj(src, dst, length=1024 * 1024)
                    dst.flush()
                    os.fsync(dst.fileno())
                last_err = None
                break
            except (PermissionError, OSError) as exc:
                last_err = exc
                if attempt < 2:
                    time.sleep(0.1 * (attempt + 1))

        if last_err is not None:
            try:
                os.unlink(tmp_copy)
            except OSError:
                pass
            raise last_err

        try:
            yield tmp_copy
        finally:
            try:
                os.unlink(tmp_copy)
            except OSError as exc:
                logger.warning("Failed to remove temp MDB snapshot", path=tmp_copy, error=str(exc))
