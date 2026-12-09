from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
import time

from cooper_bot.commands.commands import BotState, _STATE_TTL_PENDING_HANDIN_SECONDS, dispatch
from cooper_bot.modules.handin.handinsvc import HandinService
from cooper_bot.modules.handin.pending import PendingHandin
from cooper_bot.modules.history.recovery_store import RecoveryStore


async def test_private_handin_snapshot_restores_queue_and_numbering(tmp_path):
    path = tmp_path / "inbox" / "42" / "作业.pdf"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"homework")
    handin = SimpleNamespace(inbox_dir=path.parent.parent, file_sha256=HandinService.file_sha256)
    old = BotState()
    stamp = time.time() - 86400
    old.pending_handin_files[42] = [{"path": str(path), "name": path.name, "ts": stamp,
                                     "sha256": handin.file_sha256(path)}]
    old.pending_handin_choose[42] = {"ts": stamp, "mode": "submit", "task_ids": ["task-b", "task-a"]}
    db = tmp_path / "recovery.sqlite3"
    pending = PendingHandin(old, handin, RecoveryStore(db), _STATE_TTL_PENDING_HANDIN_SECONDS)
    await pending.save(90, 42, pending.capture(42))
    restored = BotState()
    restarted = PendingHandin(restored, handin, RecoveryStore(db), _STATE_TTL_PENDING_HANDIN_SECONDS)
    await restarted.restore(91, 42)
    assert restored.pending_handin_files == {}
    await restarted.restore(90, 42)
    assert restored.pending_handin_files[42][0]["path"] == str(path.resolve())
    assert restored.pending_handin_choose[42]["task_ids"] == ["task-b", "task-a"]


async def test_restore_drops_paths_outside_users_inbox_and_corrupt_files(tmp_path):
    root = tmp_path / "inbox"
    for user in (42, 43):
        path = root / str(user) / "task.txt"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"homework")
    db = RecoveryStore(tmp_path / "recovery.sqlite3")
    now = time.time()
    await db.save_handin(90, 42, {"files": [
        {"path": "../43/task.txt", "ts": now, "sha256": HandinService.file_sha256(root / "43" / "task.txt")},
        {"path": "task.txt", "ts": now, "sha256": "0" * 64},
    ], "overwrite": {"path": "../43/task.txt", "ts": now, "task_id": "a"}})
    state = BotState()
    handin = SimpleNamespace(inbox_dir=root, file_sha256=HandinService.file_sha256)
    await PendingHandin(state, handin, db, _STATE_TTL_PENDING_HANDIN_SECONDS).restore(90, 42)
    assert not state.pending_handin_files and not state.pending_handin_overwrite


def test_offline_file_staging_checks_size_and_cache_root(tmp_path, monkeypatch):
    from cooper_bot.modules.handin import handinsvc

    cache = tmp_path / "cache"
    cache.mkdir()
    (cache / "download").write_bytes(b"123")
    (tmp_path / "outside").write_bytes(b"123")
    monkeypatch.setattr(handinsvc, "NAPCAT_TEMP_HOST_DIR", cache)
    monkeypatch.setattr(handinsvc, "NAPCAT_TEMP_CONTAINER_DIR", "/napcat/cache")
    service = HandinService.__new__(HandinService)
    service.inbox_dir = tmp_path / "inbox"
    service.log = Mock()
    ok, _, path = service.download_to_inbox(42, "work.txt", "/napcat/cache/../outside", 3, require_complete=True)
    assert not ok and path is None
    # The local cache may be incomplete when NapCat acknowledges the message.
    monkeypatch.setattr(handinsvc.time, "sleep", lambda _: None)
    ok, _, path = service.download_to_inbox(42, "work.txt", "/napcat/cache/download", 4, require_complete=True)
    assert not ok and path is None
    assert list((service.inbox_dir / "42").iterdir()) == []
    ok, _, path = service.download_to_inbox(42, "work.txt", "/napcat/cache/download", 3, require_complete=True)
    assert ok and Path(path).read_bytes() == b"123"


async def test_replayed_private_file_gets_fresh_source_and_enters_inbox(tmp_path, monkeypatch):
    from cooper_bot.commands import commands
    from cooper_bot.modules.handin import handinsvc

    cache = tmp_path / "cache"
    cache.mkdir()
    (cache / "download").write_bytes(b"123")
    monkeypatch.setattr(handinsvc, "NAPCAT_TEMP_HOST_DIR", cache)
    monkeypatch.setattr(handinsvc, "NAPCAT_TEMP_CONTAINER_DIR", "/napcat/cache")
    monkeypatch.setattr(commands, "reply", AsyncMock())
    service = HandinService.__new__(HandinService)
    service.inbox_dir = tmp_path / "inbox"
    service.log = Mock()
    service.list_active_tasks = lambda: []
    api = SimpleNamespace(get_file=AsyncMock(return_value={
        "status": "ok", "retcode": 0, "data": {"file": "/napcat/cache/download"},
    }))
    ctx = SimpleNamespace(scene="private_friend", user_id=42, level=1)
    state = BotState()
    stamp = int(time.time()) - 86400
    event = {"_qq_replayed": "file", "time": stamp, "message": [
        {"type": "file", "data": {"file": "作业.txt", "file_id": "file-42", "size": 3, "url": "https://old.invalid"}}
    ]}
    await dispatch(api, ctx, event, "", Mock(), Mock(), state, service)
    assert api.get_file.await_args.args == ("file-42",)
    entry = state.pending_handin_files[42][0]
    assert entry["received_at"] == stamp
    assert Path(entry["path"]).read_bytes() == b"123"
