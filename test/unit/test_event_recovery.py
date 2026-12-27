import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from cooper_bot.commands import commands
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


async def test_partial_history_recovers_verified_rows_and_does_not_advance_watermark(tmp_path, monkeypatch):
    now = [10000]
    monkeypatch.setattr("time.time", lambda: now[0])
    store = RecoveryStore(tmp_path / "recovery.sqlite3")
    history = MessageHistoryService(store=store)
    scope = "private:10"
    assert await store.coverage(90, scope) == 10000
    now[0] = 11200
    cutoff = 11000
    earlier = event(1, 10500, scene="private", message="/help", message_seq=8)
    later = event(2, 10500, scene="private", message="/get 1", message_seq=9)
    current = event(4, 11010, scene="private", message="/find live")
    wrong_peer = event(5, 10400, scene="private", user=11, message="/ping")
    missed = event(6, 10300, scene="private", message="/whoami")
    attempts = [0]
    routed = []

    async def route(row, upper):
        assert upper == cutoff and row["sub_type"] == "friend"
        assert mark_replay(row, upper, row["message"])
        if await store.claim(90, *delivery_key(row), row["time"], replay=True):
            routed.append((row["message_id"], row["_qq_replayed"]))

    async def call(action, params, **_):
        if action == "get_login_info":
            data = {"user_id": 90}
        elif action == "get_friend_list":
            data = [{"user_id": 10}]
        elif "message_seq" not in params:
            data = {"messages": [later, wrong_peer, earlier, current] if not attempts[0] else [earlier, later, current]}
        elif not attempts[0]:
            raise TimeoutError()
        elif params["message_seq"] != missed["message_id"]:
            data = {"messages": [missed, earlier]}
        else:
            data = {"messages": []}
        return {"status": "ok", "retcode": 0, "data": data}

    api = SimpleNamespace(call=call)
    assert not await recover_scopes(api, history, [], [10], route, Mock(), upper=cutoff)
    assert routed == [(1, "query"), (2, "confirm")]
    assert await store.coverage(90, scope) == 10000
    assert await store.read_scan(90, scope) is None

    attempts[0] += 1
    assert await recover_scopes(api, history, [], [10], route, Mock(), upper=cutoff)
    assert routed == [(1, "query"), (2, "confirm"), (6, "query")]
    assert await store.coverage(90, scope) == cutoff


async def test_history_budget_saves_a_cursor_and_resumes_after_restart(tmp_path, monkeypatch):
    clock = [10000]
    monkeypatch.setattr("time.time", lambda: clock[0])
    path = tmp_path / "recovery.sqlite3"
    store = RecoveryStore(path)
    assert await store.coverage(90, "private:10") == 10000
    clock[0] = 11200
    history = MessageHistoryService(store=store)
    inbox = [event(1, 9800, scene="private")]
    inbox.extend(event(i, 10400+i, scene="private", message="/ping", message_seq=i) for i in range(2, 26))
    inbox.append(event(26, 11010, scene="private", message="/whoami", message_seq=26))
    requested = []
    delivered = []

    async def call(action, params, **kwargs):
        if action == "get_login_info":
            data = {"user_id": 90}
        elif action == "get_friend_list":
            data = [{"user_id": 10}]
        else:
            cursor = params.get("message_seq")
            requested.append(cursor)
            idx = len(inbox)-1 if cursor is None else next(i for i, row in enumerate(inbox) if row["message_id"] == cursor)
            page = inbox[idx:idx + 1] if cursor is None else inbox[max(0, idx - 1):idx + 1]
            data = {"messages": page}
        return {"status": "ok", "retcode": 0, "data": data}

    async def route(row, cutoff):
        if await history.store.claim(90, *delivery_key(row), row["time"], replay=True):
            delivered.append((row["message_id"], cutoff))
        return True

    api = SimpleNamespace(call=call)
    first = await recover_scopes(api, history, [], [10], route, Mock(), upper=11000)
    assert not first and first.continuing and len(requested) == 20
    checkpoint = await store.read_scan(90, "private:10")
    assert checkpoint is not None and checkpoint == (11000, {"message_id": 7, "stamp": 10407, "seq": 7})
    assert await store.coverage(90, "private:10") == 10000
    assert (26, 11000) not in delivered

    history = MessageHistoryService(store=RecoveryStore(path))
    requested.clear()
    next_window = await recover_scopes(api, history, [], [10], route, Mock(), upper=11200)
    assert not next_window and next_window.continuing
    assert requested[0] == 7
    assert await history.store.coverage(90, "private:10") == 11000
    assert await history.store.read_scan(90, "private:10") is None
    assert set(delivered) == {(i, 11000) for i in range(2, 26)} and len(delivered) == 24

    closed = await recover_scopes(api, history, [], [10], route, Mock(), upper=11200)
    assert closed and not closed.continuing
    assert delivered[-1] == (26, 11200)
    assert await history.store.coverage(90, "private:10") == 11200


async def test_failed_route_leaves_scope_retryable(tmp_path, monkeypatch):
    now = [10000]
    monkeypatch.setattr("time.time", lambda: now[0])
    store = RecoveryStore(tmp_path / "recovery.sqlite3")
    history = MessageHistoryService(store=store)
    assert await store.coverage(90, "private:10") == 10000
    now[0] = 11000
    inbound = event(1, 10500, scene="private", message="/ping")

    async def call(action, params, **_):
        if action == "get_login_info":
            data = {"user_id": 90}
        elif action == "get_friend_list":
            data = [{"user_id": 10}]
        else:
            data = {"messages": [] if "message_seq" in params else [inbound]}
        return {"status": "ok", "retcode": 0, "data": data}

    api = SimpleNamespace(call=call)
    route = AsyncMock(side_effect=[False, True])
    assert not await recover_scopes(api, history, [], [10], route, Mock())
    assert await store.coverage(90, "private:10") == 10000
    assert await recover_scopes(api, history, [], [10], route, Mock())
    assert await store.coverage(90, "private:10") == 11000
    assert route.await_count == 2


async def test_offline_group_mutation_only_sends_confirmation_in_verified_private_context(monkeypatch):
    monkeypatch.setattr(commands, "_claim_recent_reply", lambda _key: True)
    ctx = SimpleNamespace(scene="group", group_id=20, user_id=10, level=1)
    ack = {"status": "ok", "retcode": 0, "data": {"message_id": 23}}
    api = SimpleNamespace(send_private_msg=AsyncMock(return_value=ack), upload_group_file=AsyncMock())
    logsvc = SimpleNamespace(log=Mock(), log_out=Mock())
    original = event(1, message="/get 1", _qq_replayed="confirm")
    await commands.dispatch(api=api, ctx=ctx, evt=original, text="/get 1", filesvc=Mock(), logsvc=logsvc,
                            state=commands.BotState(), handin=Mock())
    assert api.send_private_msg.await_count == 1
    assert api.send_private_msg.await_args.args[0] == 10
    assert "重新发送" in api.send_private_msg.await_args.args[1]
    assert api.send_private_msg.await_args.kwargs == {"group_id": 20}
    api.upload_group_file.assert_not_awaited()
