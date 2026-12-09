import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from cooper_bot.modules.history.event_recovery import delivery_key, mark_replay
from cooper_bot.modules.history.historysvc import MessageHistoryService
from cooper_bot.modules.history.offline_sync import recover_scopes
from cooper_bot.modules.history.recovery_store import RecoveryStore
from test.unit.test_message_history import event


async def test_power_cycle_suppresses_answered_and_interrupted_deliveries(tmp_path, monkeypatch):
    now = [10000]
    monkeypatch.setattr("time.time", lambda: now[0])
    path = tmp_path / "recovery.sqlite3"
    online = RecoveryStore(path)
    first = event(1, now[0], message="/ping")
    interrupted = event(2, now[0], message="/get 1")
    assert await online.claim(90, *delivery_key(first), first["time"])
    await online.complete(90, *delivery_key(first))
    assert await online.claim(90, *delivery_key(interrupted), interrupted["time"])
    now[0] += 86400
    restored = RecoveryStore(path)
    for replayed in (first, interrupted):
        assert mark_replay(replayed, now[0], replayed["message"])
        assert not await restored.claim(90, *delivery_key(replayed), replayed["time"], replay=True)
    new = event(3, now[0] - 3600, message="/find practice")
    assert mark_replay(new, now[0], new["message"]) and new["_qq_replayed"] == "query"
    outcomes = await asyncio.gather(*(RecoveryStore(path).claim(90, *delivery_key(new), new["time"], replay=True)
                                      for _ in range(4)))
    assert outcomes.count(True) == 1
    previous_install = event(4, 9999, message="/ping")
    assert not await restored.claim(90, *delivery_key(previous_install), previous_install["time"], replay=True)


def test_replay_never_enters_generic_dispatch(monkeypatch):
    monkeypatch.setattr("time.time", lambda: 10000)
    for text in ("/kick on", "/get 1", "/执行工具命令", "done", "2"):
        row = event(-10, 9900, scene="private", message=text)
        assert mark_replay(row, 10000, text) and row["_qq_replayed"] == "confirm"
    plain = event(-10, 9900, message="普通消息")
    assert not mark_replay(plain, 10000, plain["message"])


async def test_group_file_notice_and_file_listing_share_send_claim(tmp_path, monkeypatch):
    monkeypatch.setattr("time.time", lambda: 10000)
    store = RecoveryStore(tmp_path / "recovery.sqlite3")
    assert await store.claim(90, "group:20", "file_digest", "/raw-id", 10000, alias="a:10:2:10000")
    restarted = RecoveryStore(store.path)
    assert not await restarted.claim(90, "group:20", "file_digest", "encoded-id", 10000, alias="a:10:2:10000")
    assert await restarted.claim(90, "group:21", "file_digest", "encoded-id", 10000, alias="a:10:2:10000")


async def test_opt_in_poll_only_routes_verified_scopes_and_orders_history(tmp_path, monkeypatch):
    now = [10000]
    monkeypatch.setattr("time.time", lambda: now[0])
    history = MessageHistoryService(store=RecoveryStore(tmp_path / "recovery.sqlite3"))
    await history.store.coverage(90, "group:20")
    now[0] = 11000
    route = AsyncMock()

    async def call(action, params, **kwargs):
        if action == "get_login_info":
            data = {"user_id": 90}
        elif action == "get_friend_list":
            data = [{"user_id": 10}]
        elif action == "get_friend_msg_history":
            assert params["user_id"] == 10
            data = {"messages": []}
        elif action == "get_group_msg_history":
            assert params["group_id"] == 20
            data = {"messages": [] if "message_seq" in params else [
                event(2, 10500, message="/find b"), event(1, 10400, message="/find a"),
            ]}
        else:
            assert action == "get_group_root_files"
            data = {"files": [], "folders": []}
        return {"status": "ok", "retcode": 0, "data": data}

    assert await recover_scopes(SimpleNamespace(call=call), history, [20], [10, 11], route, Mock())
    assert [call.args[0]["message_id"] for call in route.await_args_list] == [1, 2]
    assert await history.store.coverage(90, "group:20") == 11000
