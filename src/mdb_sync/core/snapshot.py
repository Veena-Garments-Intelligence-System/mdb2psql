from contextlib import contextmanager
import ctypes
import errno
import json
import ntpath
import os
import shutil
import subprocess
import tempfile
import time
from typing import Iterator

from src.mdb_sync.logging_config import get_logger

logger = get_logger(__name__)

_VALID_SNAPSHOT_MODES = frozenset({"auto", "vss", "copy", "direct"})
_DRIVE_FIXED = 3

_VSS_CREATE_PS = (
    "$ErrorActionPreference = 'Stop'; "
    "$res = Invoke-CimMethod -ClassName Win32_ShadowCopy -MethodName Create "
    "-Arguments @{ Volume = $env:MDB_VSS_VOLUME; Context = 'ClientAccessible' }; "
    "if ($res.ReturnValue -ne 0 -or -not $res.ShadowID) { "
    "throw ('Win32_ShadowCopy.Create failed with ReturnValue=' + $res.ReturnValue) }; "
    "$sid = [string]$res.ShadowID; "
    "try { "
    "$shadow = Get-CimInstance -ClassName Win32_ShadowCopy -Filter (\"ID='{0}'\" -f $sid); "
    "if (-not $shadow -or -not $shadow.DeviceObject) { throw 'ShadowCopy DeviceObject missing' }; "
    "@{ id = $sid; device = [string]$shadow.DeviceObject } | ConvertTo-Json -Compress "
    "} catch { "
    "Get-CimInstance -ClassName Win32_ShadowCopy -Filter (\"ID='{0}'\" -f $sid) "
    "-ErrorAction SilentlyContinue | Remove-CimInstance -ErrorAction SilentlyContinue; "
    "throw "
    "}"
)

_VSS_DELETE_PS = (
    "Get-CimInstance -ClassName Win32_ShadowCopy "
    "-Filter (\"ID='{0}'\" -f $env:MDB_VSS_ID) -ErrorAction SilentlyContinue | "
    "Remove-CimInstance -ErrorAction SilentlyContinue"
)


class SnapshotTornError(RuntimeError):
    """Raised when the source .mdb changes mid-copy and cannot yield a consistent file copy."""


class VSSUnavailableError(RuntimeError):
    """Raised when a Windows Volume Shadow Copy snapshot cannot be created for the source path."""


class InsufficientDiskSpaceError(OSError):
    """Raised when target snapshot directory lacks at least 2x the source MDB size in free space."""


def _ensure_sufficient_disk_space(source_path: str, target_dir: str) -> None:
    """Require at least 2x source MDB file size free in target_dir before copying."""
    os.makedirs(target_dir, exist_ok=True)
    if not os.path.exists(source_path):
        return
    mdb_size = os.path.getsize(source_path)
    required_bytes = mdb_size * 2
    free_bytes = shutil.disk_usage(target_dir).free
    if free_bytes < required_bytes:
        raise InsufficientDiskSpaceError(
            errno.ENOSPC,
            f"Insufficient free disk space in {target_dir}: free={free_bytes} bytes, "
            f"required={required_bytes} bytes (2x {mdb_size} bytes)",
        )


def _split_windows_volume(mdb_path: str) -> tuple[str, str]:
    normalized = mdb_path.replace("/", "\\")
    abs_win = ntpath.abspath(normalized)
    drive, tail = ntpath.splitdrive(abs_win)
    if not drive or drive.startswith("\\\\"):
        raise VSSUnavailableError(f"VSS requires a local drive letter path, got: {mdb_path}")
    return f"{drive}\\", tail.lstrip("\\")


def _is_fixed_windows_volume(volume: str) -> bool:
    if os.name != "nt":
        return False
    kernel32 = getattr(ctypes, "windll", None)
    if kernel32 is None:
        return False
    return int(kernel32.kernel32.GetDriveTypeW(volume)) == _DRIVE_FIXED


def _create_vss_shadow(volume: str) -> tuple[str, str]:
    env = os.environ.copy()
    env["MDB_VSS_VOLUME"] = volume
    try:
        proc = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", _VSS_CREATE_PS],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
    except (FileNotFoundError, subprocess.SubprocessError, OSError) as exc:
        detail = getattr(exc, "stderr", "") or str(exc)
        raise VSSUnavailableError(f"Failed to create VSS shadow copy for {volume}: {detail.strip()}") from exc

    try:
        payload = json.loads((proc.stdout or "").strip())
        shadow_id = str(payload["id"])
        device_object = str(payload["device"])
    except (ValueError, KeyError, TypeError) as exc:
        raise VSSUnavailableError(f"Unexpected VSS output: {proc.stdout!r}") from exc

    if not shadow_id or not device_object:
        raise VSSUnavailableError(f"Incomplete VSS shadow metadata: {payload!r}")
    return shadow_id, device_object


def _delete_vss_shadow(shadow_id: str) -> None:
    env = os.environ.copy()
    env["MDB_VSS_ID"] = shadow_id
    try:
        subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", _VSS_DELETE_PS],
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
    except Exception as exc:
        logger.warning("Failed to delete temporary VSS shadow copy", shadow_id=shadow_id, error=str(exc))


def _copy_file_with_retries(source_path: str, dest_path: str) -> None:
    last_err: Exception | None = None
    for attempt in range(3):
        try:
            with open(source_path, "rb") as src, open(dest_path, "wb") as dst:
                shutil.copyfileobj(src, dst, length=1024 * 1024)
                dst.flush()
                os.fsync(dst.fileno())
            return
        except (PermissionError, OSError) as exc:
            last_err = exc
            if attempt < 2:
                time.sleep(0.1 * (attempt + 1))
    if last_err is not None:
        raise last_err


def _copy_to_temp(
    source_path: str,
    target_dir: str,
    verify_source_stat: bool,
    retry_attempts: int,
    retry_delay_seconds: float,
) -> str:
    os.makedirs(target_dir, exist_ok=True)
    _ensure_sufficient_disk_space(source_path, target_dir)
    attempts = max(1, retry_attempts) if verify_source_stat else 1

    for attempt in range(1, attempts + 1):
        fd, tmp_copy = tempfile.mkstemp(prefix="mdb_rep_snap_", suffix=".mdb", dir=target_dir)
        os.close(fd)
        try:
            before_stat = SnapshotManager.get_file_stat(source_path) if verify_source_stat else None
            _copy_file_with_retries(source_path, tmp_copy)
            if verify_source_stat:
                after_stat = SnapshotManager.get_file_stat(source_path)
                if after_stat != before_stat:
                    raise SnapshotTornError(
                        f"Source MDB {source_path} changed during snapshot copy (attempt {attempt}/{attempts})"
                    )
            return tmp_copy
        except SnapshotTornError as exc:
            try:
                os.unlink(tmp_copy)
            except OSError:
                pass
            if attempt >= attempts:
                raise
            logger.warning(
                "Source MDB modified mid-copy; retrying snapshot",
                attempt=attempt,
                max_attempts=attempts,
                error=str(exc),
            )
            if retry_delay_seconds > 0:
                time.sleep(retry_delay_seconds)
        except BaseException:
            try:
                os.unlink(tmp_copy)
            except OSError:
                pass
            raise

    raise SnapshotTornError(f"Failed to capture consistent snapshot of {source_path}")


def _snapshot_via_vss(mdb_path: str, target_dir: str) -> str:
    if os.name != "nt":
        raise VSSUnavailableError("VSS snapshots are only supported on Windows")

    volume, rel_path = _split_windows_volume(mdb_path)
    if not _is_fixed_windows_volume(volume):
        raise VSSUnavailableError(f"Volume {volume} is not a local fixed disk")
    _ensure_sufficient_disk_space(mdb_path, target_dir)

    shadow_id, device_object = _create_vss_shadow(volume)
    try:
        vss_source = f"{device_object.rstrip(chr(92))}\\{rel_path}"
        return _copy_to_temp(
            source_path=vss_source,
            target_dir=target_dir,
            verify_source_stat=False,
            retry_attempts=1,
            retry_delay_seconds=0.0,
        )
    finally:
        _delete_vss_shadow(shadow_id)


class SnapshotManager:
    """Manages fast file-stat change detection and consistent local .mdb shadow snapshots."""

    _vss_fallback_logged: bool = False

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
        mode: str = "direct",
        retry_attempts: int = 3,
        retry_delay_seconds: float = 2.0,
        use_snapshot_copy: bool | None = None,
    ) -> Iterator[str]:
        """Provides the source MDB path directly by default, or copies only when opted in."""
        normalized_mode = (mode or "direct").strip().lower()
        if normalized_mode not in _VALID_SNAPSHOT_MODES:
            raise ValueError(
                f"Invalid SNAPSHOT_MODE {mode!r}; expected one of {sorted(_VALID_SNAPSHOT_MODES)}"
            )

        if use_snapshot_copy is False or normalized_mode == "direct":
            yield mdb_path
            return

        target_dir = snapshot_dir or tempfile.gettempdir()
        tmp_copy: str | None = None

        if normalized_mode == "vss":
            tmp_copy = _snapshot_via_vss(mdb_path, target_dir)
        elif normalized_mode == "auto" and os.name == "nt":
            try:
                tmp_copy = _snapshot_via_vss(mdb_path, target_dir)
            except (VSSUnavailableError, OSError) as exc:
                if not SnapshotManager._vss_fallback_logged:
                    logger.warning(
                        "VSS snapshot unavailable; falling back to verified file copy",
                        mdb_path=mdb_path,
                        error=str(exc),
                    )
                    SnapshotManager._vss_fallback_logged = True
                tmp_copy = _copy_to_temp(
                    source_path=mdb_path,
                    target_dir=target_dir,
                    verify_source_stat=True,
                    retry_attempts=retry_attempts,
                    retry_delay_seconds=retry_delay_seconds,
                )
        else:
            tmp_copy = _copy_to_temp(
                source_path=mdb_path,
                target_dir=target_dir,
                verify_source_stat=True,
                retry_attempts=retry_attempts,
                retry_delay_seconds=retry_delay_seconds,
            )

        try:
            yield tmp_copy
        finally:
            if tmp_copy is not None:
                try:
                    os.unlink(tmp_copy)
                except OSError as exc:
                    logger.warning("Failed to remove temp MDB snapshot", path=tmp_copy, error=str(exc))
