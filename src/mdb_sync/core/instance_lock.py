import ctypes
import hashlib
import os
from typing import Any

from src.mdb_sync.logging_config import get_logger

logger = get_logger(__name__)

_ERROR_ALREADY_EXISTS = 183


class SingleInstanceError(RuntimeError):
    """Raised when another instance of the replicator already holds the single-instance lock."""


class SingleInstanceLock:
    """Cross-platform single-instance lock using OS file locking and Windows named mutex."""

    def __init__(self, lock_path: str):
        self.lock_path = os.path.abspath(os.path.expanduser(lock_path))
        self._fd: int | None = None
        self._mutex_handle: Any = None
        self._acquired = False

    def acquire(self) -> None:
        if self._acquired:
            return

        parent = os.path.dirname(self.lock_path)
        if parent:
            os.makedirs(parent, exist_ok=True)

        if os.name == "nt":
            self._acquire_windows_mutex()

        flags = os.O_CREAT | os.O_RDWR
        fd = os.open(self.lock_path, flags, 0o600)
        try:
            self._lock_fd(fd)
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
            os.fsync(fd)
        except Exception:
            try:
                os.close(fd)
            except OSError:
                pass
            self._release_windows_mutex()
            raise

        self._fd = fd
        self._acquired = True
        logger.info("Acquired single-instance lock", lock_path=self.lock_path, pid=os.getpid())

    def _acquire_windows_mutex(self) -> None:
        kernel32 = getattr(ctypes, "windll", None)
        if kernel32 is None:
            return
        digest = hashlib.sha256(self.lock_path.lower().encode("utf-8")).hexdigest()[:16]
        mutex_name = f"Local\\mdb2psql_{digest}"
        handle = kernel32.kernel32.CreateMutexW(None, False, mutex_name)
        if not handle:
            raise SingleInstanceError(f"Failed to create Windows named mutex {mutex_name}")
        last_err = kernel32.kernel32.GetLastError()
        if last_err == _ERROR_ALREADY_EXISTS:
            kernel32.kernel32.CloseHandle(handle)
            raise SingleInstanceError(
                f"Another replicator instance is already running (mutex={mutex_name}, lock={self.lock_path})"
            )
        self._mutex_handle = handle

    def _release_windows_mutex(self) -> None:
        if self._mutex_handle is not None and os.name == "nt":
            kernel32 = getattr(ctypes, "windll", None)
            if kernel32 is not None:
                try:
                    kernel32.kernel32.CloseHandle(self._mutex_handle)
                except Exception:
                    pass
            self._mutex_handle = None

    def _lock_fd(self, fd: int) -> None:
        if os.name == "nt":
            import msvcrt

            try:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)  # type: ignore[attr-defined]
            except OSError as exc:
                raise SingleInstanceError(
                    f"Another replicator instance holds lock file {self.lock_path}"
                ) from exc
        else:
            import fcntl

            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise SingleInstanceError(
                    f"Another replicator instance holds lock file {self.lock_path}"
                ) from exc

    def release(self) -> None:
        if self._fd is not None:
            try:
                if os.name == "nt":
                    import msvcrt

                    try:
                        os.lseek(self._fd, 0, os.SEEK_SET)
                        msvcrt.locking(self._fd, msvcrt.LK_UNLCK, 1)  # type: ignore[attr-defined]
                    except OSError:
                        pass
                else:
                    import fcntl

                    try:
                        fcntl.flock(self._fd, fcntl.LOCK_UN)
                    except OSError:
                        pass
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None

        self._release_windows_mutex()
        self._acquired = False

    def __enter__(self) -> "SingleInstanceLock":
        self.acquire()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.release()
