"""Keep NapCat upload copies until the upload outcome is safe to clean up."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import re
import threading
import time


_MARKERS = ".cooper-upload-jobs"
_STAGED_NAME = re.compile(r'[A-Za-z0-9._-]*_[a-f0-9]{10}(?:\.[^<>:"/\\|?*\x00-\x1f]+)?')
_ACTIVE: set[Path] = set()
_LOCK = threading.Lock()
_CONFIRMED_RETENTION = 15 * 60
_UNKNOWN_RETENTION = 24 * 60 * 60


def _record(marker: Path, status: str, expires: float) -> None:
    pending = marker.with_suffix(".tmp")
    pending.write_text(json.dumps({"status": status, "expires": expires}), encoding="utf-8")
    pending.replace(marker)


def reserve(host_dir: Path, name: str) -> Path:
    if not _STAGED_NAME.fullmatch(name):
        raise ValueError("invalid upload staging name")
    marker_dir = host_dir / _MARKERS
    marker_dir.mkdir(exist_ok=True)
    if marker_dir.resolve() != host_dir.resolve() / _MARKERS:
        raise OSError("invalid upload marker directory")
    marker = marker_dir / (name + ".json")
    with _LOCK:
        _record(marker, "uploading", time.time() + _UNKNOWN_RETENTION)
        _ACTIVE.add(marker)
    return marker


def finish(marker: Path, outcome: bool | None) -> None:
    status = "unknown" if outcome is None else ("confirmed" if outcome else "failed")
    retention = _UNKNOWN_RETENTION if outcome is None else _CONFIRMED_RETENTION
    with _LOCK:
        if marker not in _ACTIVE:
            return
        try:
            _record(marker, status, time.time() + retention)
        finally:
            # If the write fails, the original marker still has the crash retention window.
            _ACTIVE.discard(marker)


def finish_container_upload(
    container_path: str,
    outcome: bool | None,
    mounts: tuple[tuple[str, Path], ...],
) -> None:
    parent, _, name = container_path.rpartition("/")
    if not _STAGED_NAME.fullmatch(name):
        return
    for mount, host in mounts:
        if parent == mount.rstrip("/"):
            finish(host / _MARKERS / (name + ".json"), outcome)
            return


def reap(group_dir: Path, private_dir: Path, *, now: float | None = None) -> int:
    now = time.time() if now is None else now
    cleaned = 0
    for host in (group_dir, private_dir):
        marker_dir = host / _MARKERS
        if marker_dir.resolve() != host.resolve() / _MARKERS:
            continue
        for marker in marker_dir.glob("*.json"):
            name = marker.stem
            if not _STAGED_NAME.fullmatch(name) or marker.is_symlink():
                continue
            with _LOCK:
                if marker in _ACTIVE:
                    continue
                try:
                    expires = float(json.loads(marker.read_text(encoding="utf-8"))["expires"])
                    if not (0 < expires <= now):
                        continue
                    (host / name).unlink(missing_ok=True)
                    if host == group_dir:
                        (private_dir / name).unlink(missing_ok=True)
                    marker.unlink(missing_ok=True)
                    cleaned += 1
                except (OSError, ValueError, KeyError, TypeError):
                    # Invalid markers never authorize removal; busy files are retried.
                    continue
    return cleaned


async def cleanup_loop(log, group_dir: Path, private_dir: Path) -> None:
    while True:
        try:
            cleaned = await asyncio.to_thread(reap, group_dir, private_dir)
            if cleaned:
                log.info(f"上传暂存清理：已清理 {cleaned} 个发送任务")
        except OSError as error:
            log.warning(f"上传暂存清理失败：{type(error).__name__}")
        await asyncio.sleep(5 * 60)
