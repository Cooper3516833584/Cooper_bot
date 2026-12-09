"""Persist only the private hand-in workflow that owns inbox files."""
from __future__ import annotations

import asyncio
import time
from pathlib import Path


_STEPS = ("wait_done", "zip_name", "name_input", "choose", "overwrite")


class PendingHandin:
    def __init__(self, state, handin, store, ttl):
        self.state = state
        self.handin = handin
        self.store = store
        self.ttl = ttl
        self._loaded = set()

    def _inbox(self, user):
        root = self.handin.inbox_dir.resolve()
        path = (root / str(user)).resolve()
        if path.parent != root or path.name != str(user):
            raise ValueError("invalid handin inbox")
        return path

    def _check_path(self, user, value, *, saved):
        if not isinstance(value, str) or not value:
            raise ValueError("invalid handin filename")
        root = self._inbox(user)
        path = Path(value)
        if saved:
            if path.anchor:
                raise ValueError("absolute handin filename")
            path = root / path
        path = path.resolve()
        if not path.is_relative_to(root) or not path.is_file() or path.name.endswith(".part"):
            raise ValueError("invalid handin file")
        return str(path) if saved else path.relative_to(root).as_posix()

    def _snapshot(self, user, data, *, saved):
        files = []
        floor = time.time() - self.ttl
        source_files = data.get("files", [])
        latest = max((float(item.get("ts", 0)) for item in source_files), default=0)
        for field in _STEPS:
            item = data.get(field)
            if item:
                latest = max(latest, float(item.get("ts", 0)))
        if latest < floor:
            return {}
        for item in source_files:
            try:
                path = self._check_path(user, item.get("path"), saved=saved)
                if saved and self.handin.file_sha256(Path(path)) != item.get("sha256"):
                    continue
                files.append(dict(item, path=path))
            except (OSError, ValueError):
                continue
        if not files:
            return {}
        result = {"files": files}
        # If a file disappeared, require the user to select a task again for the remaining files.
        if len(files) != len(source_files):
            result["wait_done"] = {"ts": latest}
            return result
        for field in _STEPS:
            item = data.get(field)
            if not item or (field == "choose" and item.get("mode") != "submit"):
                continue
            if field == "overwrite":
                try:
                    path = self._check_path(user, item.get("path"), saved=saved)
                except (OSError, ValueError):
                    continue
                if not any(entry["path"] == path for entry in files):
                    continue
                item = dict(item, path=path)
            result[field] = item
        return result

    async def restore(self, bot, user):
        key = (bot, user)
        if key in self._loaded:
            return
        data = await self.store.read_handin(bot, user)
        restored = await asyncio.to_thread(self._snapshot, user, data, saved=True)
        for field, value in restored.items():
            getattr(self.state, f"pending_handin_{field}")[user] = value
        self._loaded.add(key)

    def capture(self, user):
        data = {field: getattr(self.state, f"pending_handin_{field}").get(user)
                for field in _STEPS}
        data["files"] = self.state.pending_handin_files.get(user, [])
        return data

    async def save(self, bot, user, data):
        snapshot = await asyncio.to_thread(self._snapshot, user, data, saved=False)
        await self.store.save_handin(bot, user, snapshot)
