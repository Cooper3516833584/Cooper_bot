import asyncio
import io
import json
from urllib.error import HTTPError
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import client
from cooper_bot.core.onebot import OneBotAPI
from cooper_bot.modules.calendar.submission_labels import SUBMISSION_LABEL_GROUP_ID
from cooper_bot.modules.history.historysvc import MessageHistoryService
from cooper_bot.modules.history.recovery_store import RecoveryStore
from test.unit.test_onebot_message_context import _service, event


def test_self_messages_are_observed_but_never_routable_and_capture_is_optional(monkeypatch):
    service = _service()
    vision = SimpleNamespace(ready=True, capture_context_images=False, create_slots_from_event=Mock())
    assert client._observe_chat_stream(service, vision, event(post="message_sent", user=90001, mid="sent")) is True
    assert client._observe_chat_stream(service, vision, event(user=90001, mid="self")) is True
    assert client._observe_chat_stream(service, vision, event(mid="user")) is False
    assert [row["role"] for row in service._load_active_chat_history("group:20001")] == ["assistant", "assistant", "user"]
    vision.create_slots_from_event.assert_not_called()
    vision.capture_context_images = True
    vision.create_slots_from_event.return_value = []
    client._observe_chat_stream(service, vision, event(mid="image"))
    vision.create_slots_from_event.assert_called_once()


def test_observer_failure_does_not_make_self_events_dispatchable(monkeypatch):
    monkeypatch.setattr(client, "log", SimpleNamespace(warning=Mock()))
    failed = SimpleNamespace(observe_onebot_event=Mock(side_effect=ValueError("private body")))
    assert client._observe_chat_stream(failed, None, event(post="message_sent")) is True
    assert client._observe_chat_stream(failed, None, event()) is False
    assert "private body" not in str(client.log.warning.call_args_list)


@pytest.mark.asyncio
async def test_ws_observes_before_routing_skips_self_and_rebinds_ack_after_reconnect(monkeypatch):
    service = _service()
    service.bootstrap_sync = AsyncMock()
    service.bootstrap_post_startup_sync = AsyncMock()
    completed = [asyncio.Event(), asyncio.Event()]
    apis = []
    index = [0]
    label_group = SUBMISSION_LABEL_GROUP_ID
    labeling = SimpleNamespace(group_id=label_group, observe_event=AsyncMock())
    posts = [[event(mid="first"), event(post="message_sent", mid="bot1", user=90001), event(mid="self", user=90001),
              event(group=label_group, mid="vote", message="2"),
              event(group=label_group, mid="mention", message="[CQ:at,qq=90001] 聊一下"),
              event(group=label_group, mid="chat-command", message="/aichat 你好")], [event(mid="second")]]

    class WS:
        def __init__(self, number): self.number = number
        async def __aenter__(self): return self
        async def __aexit__(self, *_): return False
        async def __aiter__(self):
            for item in posts[self.number]: yield json.dumps(item)
            await asyncio.wait_for(completed[self.number].wait(), 3)
            if self.number == 0: raise ConnectionError("reconnect")
            raise asyncio.CancelledError

    def connect(*_, **__):
        number = index[0];index[0] += 1
        return WS(number)

    def api_factory(ws, log, **kwargs):
        api = OneBotAPI(ws, log, **kwargs)
        api._call_http = AsyncMock(return_value={"status": "ok", "retcode": 0, "data": {"message_id": f"ack{ws.number}"}})
        apis.append(api)
        return api

    async def dispatch(**kwargs):
        evt = kwargs["evt"]
        assert evt["message_id"] in {"first", "second"}
        assert service.find_chat_message_by_msg_id("group:20001", evt["message_id"])
        await kwargs["api"].send_group_msg(20001, "scheduled reply")
        await kwargs["api"].send_group_msg(label_group, "label confirmation")
        completed[kwargs["api"].ws.number].set()

    original_build = client.build_ctx
    def build(evt, **kwargs):
        assert evt["message_id"] in {"first", "second"}
        assert service.find_chat_message_by_msg_id("group:20001", evt["message_id"])
        return original_build(evt, **kwargs)

    async def scheduler(*_): await asyncio.Event().wait()
    original_sleep = asyncio.sleep
    async def sleep(seconds): await original_sleep(0 if seconds == 2 else seconds)
    monkeypatch.setattr(client.websockets, "connect", connect)
    monkeypatch.setattr(client, "OneBotAPI", api_factory)
    monkeypatch.setattr(client, "build_ctx", build)
    monkeypatch.setattr(client, "dispatch", AsyncMock(side_effect=dispatch))
    monkeypatch.setattr(client, "log", SimpleNamespace(info=Mock(), warning=Mock(), error=Mock(), exception=Mock()))
    monkeypatch.setattr(client.asyncio, "sleep", sleep)
    monkeypatch.setattr(client, "_POST_SYNC_TASK", None)
    moderation = SimpleNamespace(start=AsyncMock(), close=AsyncMock(), observe_event=AsyncMock())
    speech = SimpleNamespace(group_id=20001, observe_event=AsyncMock(), scheduler_loop=scheduler)
    topic_connections, topic_closed = [], []

    async def topic_scheduler(api):
        topic_connections.append(api)
        try:
            await asyncio.Event().wait()
        finally:
            topic_closed.append(api)

    with pytest.raises(asyncio.CancelledError):
        await client._run_bot_loop(
            aisvc=service, vision_skill=None, filesvc=SimpleNamespace(build_find_index=lambda: {}), state=None,
            perm=SimpleNamespace(get_level=lambda _: 1, touch_group_speaker=Mock()),
            handin=SimpleNamespace(scheduler_loop=scheduler), calendar_service=SimpleNamespace(scheduler_loop=scheduler),
            email_notify_service=SimpleNamespace(scheduler_loop=scheduler), moderation_service=moderation,
            speech_service=speech,
            topic_reminder_service=SimpleNamespace(scheduler_loop=topic_scheduler),
            submission_labels=labeling,
        )
    await client._POST_SYNC_TASK
    assert client.dispatch.await_count == 2
    assert moderation.observe_event.await_count == 2
    assert speech.observe_event.await_count == 4
    assert len(apis) == 2
    assert topic_connections == apis and topic_closed == apis
    assert service.find_chat_message_by_msg_id("group:20001", "ack0")
    assert service.find_chat_message_by_msg_id("group:20001", "ack1")
    assert [call.args[1]["message_id"] for call in labeling.observe_event.await_args_list] == [
        "vote", "mention", "chat-command",
    ]
    assert not service._load_active_chat_history(f"group:{label_group}")


async def test_restarted_ws_routes_new_offline_command_but_never_reruns_answered_command(tmp_path, monkeypatch):
    now = [10000]
    monkeypatch.setattr("time.time", lambda: now[0])
    path = tmp_path / "qq.sqlite3"
    answered = event(mid="answered", message="/ping")
    answered["time"] = now[0]
    first_store = RecoveryStore(path)
    assert await first_store.claim(90001, "group:20001", "message", "answered", now[0])
    await first_store.complete(90001, "group:20001", "message", "answered")
    now[0] += 86400
    missed = event(mid="missed", message="/find homework")
    missed["time"] = now[0] - 3600
    sensitive = event(mid="sensitive", message="/get 1")
    sensitive["time"] = now[0] - 3500
    finished = asyncio.Event()
    seen = []

    class ReplayWS:
        async def __aenter__(self): return self
        async def __aexit__(self, *_): return False

        async def __aiter__(self):
            for item in (answered, missed, missed, sensitive):
                yield json.dumps(item)
            await asyncio.wait_for(finished.wait(), 5)
            raise asyncio.CancelledError

    async def dispatch(**kwargs):
        data = kwargs["evt"]
        seen.append((data["message_id"], data.get("_qq_replayed")))
        if data["message_id"] == "sensitive":
            finished.set()

    async def scheduler(*_):
        await asyncio.Event().wait()

    service = _service()
    service.message_history = MessageHistoryService(store=RecoveryStore(path))
    service.bootstrap_sync = AsyncMock()
    service.bootstrap_post_startup_sync = AsyncMock()
    monkeypatch.setattr(client.websockets, "connect", lambda *args, **kw: ReplayWS())
    monkeypatch.setattr(client, "dispatch", dispatch)
    monkeypatch.setattr(client, "_POST_SYNC_TASK", None)
    monkeypatch.setattr(client, "QQ_RECOVERY_GROUP_IDS", "")
    monkeypatch.setattr(client, "QQ_RECOVERY_PRIVATE_IDS", "")
    with pytest.raises(asyncio.CancelledError):
        await client._run_bot_loop(
            aisvc=service, vision_skill=None, filesvc=SimpleNamespace(build_find_index=lambda: {}), state=client.BotState(),
            perm=SimpleNamespace(get_level=lambda _: 1, touch_group_speaker=Mock()),
            handin=SimpleNamespace(scheduler_loop=scheduler), calendar_service=SimpleNamespace(scheduler_loop=scheduler),
            email_notify_service=SimpleNamespace(scheduler_loop=scheduler),
        )
    await client._POST_SYNC_TASK
    assert seen == [("missed", "query"), ("sensitive", "confirm")]


@pytest.mark.asyncio
async def test_http_recovery_uses_each_reconnect_cutoff_without_replaying_live_message(tmp_path, monkeypatch):
    clock = [11000]
    monkeypatch.setattr("time.time", lambda: clock[0])
    begin, reconnected, complete = asyncio.Event(), asyncio.Event(), asyncio.Event()
    service = _service()
    service.message_history = MessageHistoryService(store=RecoveryStore(tmp_path / "recover.sqlite3"))
    await service.message_history.store.coverage(90001, "group:20001")
    clock[0] = 11100
    service.bootstrap_sync = AsyncMock()
    service.bootstrap_post_startup_sync = AsyncMock()
    boundaries = []
    dispatched = []

    class WS:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def __aiter__(self):
            await asyncio.wait_for(begin.wait(), 5)
            yield json.dumps({"post_type": "meta_event", "meta_event_type": "heartbeat", "status": {"online": False}})
            clock[0] = 11200
            yield json.dumps({"post_type": "meta_event", "meta_event_type": "heartbeat", "status": {"online": True}})
            reconnected.set()
            await asyncio.wait_for(complete.wait(), 5)
            raise asyncio.CancelledError

    async def scan(_api, _history, groups, peers, route, _log, *, upper):
        assert groups == [20001] and peers == []
        boundaries.append(upper)
        if len(boundaries) == 1:
            begin.set()
            await asyncio.wait_for(reconnected.wait(), 5)
            older = event(mid="before", message="/ping")
            older["time"] = upper - 2
            await route(older, upper)
            live = event(mid="after", message="/ping")
            live["time"] = upper + 1
            await route(live, upper)
        elif len(boundaries) < 6:
            from cooper_bot.modules.history.offline_sync import RecoveryRound
            return RecoveryRound(False, continuing=True)
        else:
            missed_again = event(mid="second", message="/ping")
            missed_again["time"] = upper - 2
            await route(missed_again, upper)
            complete.set()
        return True

    async def dispatch(**kwargs):
        row = kwargs["evt"]
        dispatched.append((row["message_id"], row["_qq_replayed"]))

    async def scheduler(*_):
        await asyncio.Event().wait()

    monkeypatch.setattr(client.websockets, "connect", lambda *args, **kw: WS())
    monkeypatch.setattr(client, "recover_scopes", scan)
    monkeypatch.setattr(client, "dispatch", dispatch)
    monkeypatch.setattr(client, "_POST_SYNC_TASK", None)
    monkeypatch.setattr(client, "QQ_RECOVERY_GROUP_IDS", "20001")
    monkeypatch.setattr(client, "QQ_RECOVERY_PRIVATE_IDS", "")
    with pytest.raises(asyncio.CancelledError):
        await client._run_bot_loop(
            aisvc=service, vision_skill=None, filesvc=SimpleNamespace(build_find_index=lambda: {}), state=client.BotState(),
            perm=SimpleNamespace(get_level=lambda _: 1, touch_group_speaker=Mock()),
            handin=SimpleNamespace(scheduler_loop=scheduler), calendar_service=SimpleNamespace(scheduler_loop=scheduler),
            email_notify_service=SimpleNamespace(scheduler_loop=scheduler),
        )
    await client._POST_SYNC_TASK
    assert boundaries == [11100, 11200, 11200, 11200, 11200, 11200]
    assert dispatched == [("before", "query"), ("second", "query")]


@pytest.mark.asyncio
@pytest.mark.parametrize("scene", ["group", "private"])
@pytest.mark.parametrize("response", [None, {"status": "failed", "retcode": 1}, {"status": "ok", "retcode": 0, "data": {}}, {"status": "ok", "retcode": 0, "data": {"message_id": 501}}])
async def test_send_ack_is_confirmed_only_and_does_not_retry(scene, response):
    service = _service()
    api = OneBotAPI(None, Mock(), http_base="http://localhost", on_send_confirmed=service.observe_send_ack)
    api._call_http = AsyncMock(return_value=response)
    api._call_ws = AsyncMock()
    target = 20001 if scene == "group" else 10001
    assert await getattr(api, f"send_{scene}_msg")(target, "reply") is response
    api._call_http.assert_awaited_once()
    api._call_ws.assert_not_awaited()
    rows = service._load_active_chat_history(f"{scene}:{target}")
    assert len(rows) == (1 if response and response.get("data", {}).get("message_id") else 0)


@pytest.mark.parametrize("http_error", [False, True])
async def test_private_send_logs_napcat_error_fields_without_logging_token(monkeypatch, http_error):
    log = Mock()
    api = OneBotAPI(None, log, http_base="http://localhost", http_token="private-token")
    response = {"status": "failed", "retcode": 1200, "message": "发送超时", "wording": "token=private-token"}
    if http_error:
        error = HTTPError("http://localhost/send_private_msg", 400, "Bad Request", {},
                          io.BytesIO(json.dumps(response).encode()))
        monkeypatch.setattr("urllib.request.urlopen", Mock(side_effect=error))
    else:
        api._call_http = AsyncMock(return_value=response)

    assert await api.send_private_msg(10001, "原始投稿正文") is (None if http_error else response)
    original_log = log.warning.call_args_list[0].args[0]
    detail = json.loads(original_log.removeprefix("NapCat 私聊发送失败 "))
    assert detail["action"] == "send_private_msg"
    assert detail["retcode"] == 1200 and detail["message"] == "发送超时"
    assert detail["wording"] == "token=[已隐藏]"
    assert detail.get("http_status") == (400 if http_error else None)
    assert "原始投稿正文" not in original_log


@pytest.mark.asyncio
@pytest.mark.parametrize("friends,member,include_group", [
    ([{"user_id": "10001"}], None, False),
    (None, None, False),
    ([], {"group_id": "20001", "user_id": "10001"}, True),
    ([], {"group_id": 20002, "user_id": 10001}, None),
    ([], {"group_id": 20001, "user_id": 10002}, None),
])
async def test_private_group_context_requires_nonfriend_and_verified_group_member(friends, member, include_group):
    response = {"status": "ok", "retcode": 0, "data": {"message_id": 501}}
    api = OneBotAPI(None, Mock(), http_base="http://localhost")
    api.call = AsyncMock(return_value={"status": "ok", "retcode": 0, "data": friends})
    api.get_group_member_info = AsyncMock(return_value={"status": "ok", "retcode": 0, "data": member})
    api._call_http = AsyncMock(return_value=response)
    api._call_ws = AsyncMock()
    result = await api.send_private_msg(10001, "提醒", group_id=20001)

    api.call.assert_awaited_once_with("get_friend_list", {}, timeout=6.0)
    if friends == []:
        api.get_group_member_info.assert_awaited_once_with(20001, 10001, no_cache=False)
    else:
        api.get_group_member_info.assert_not_awaited()
    if include_group is None:
        assert result is None
        api._call_http.assert_not_awaited()
    else:
        params = {"user_id": 10001, "message": "提醒"}
        if include_group:
            params["group_id"] = 20001
        assert result is response
        api._call_http.assert_awaited_once_with("send_private_msg", params, timeout=6.0)
    api._call_ws.assert_not_awaited()


@pytest.mark.asyncio
async def test_ack_callback_failure_preserves_response_and_unknown_http_can_be_observed_later():
    response = {"status": "ok", "retcode": 0, "data": {"message_id": 501}}
    api = OneBotAPI(None, Mock(), http_base="http://localhost", on_send_confirmed=Mock(side_effect=RuntimeError("private")))
    api._call_http = AsyncMock(return_value=response)
    assert await api.send_private_msg(10001, "reply") is response
    assert api._call_http.await_count == 1
    service = _service()
    api._on_send_confirmed = service.observe_send_ack
    api._call_http.return_value = None
    await api.send_group_msg(20001, "reply")
    assert service._load_active_chat_history("group:20001") == []
    service.observe_onebot_event(event(post="message_sent", user=90001, mid="sent", message="reply"))
    assert len(service._load_active_chat_history("group:20001")) == 1


@pytest.mark.asyncio
async def test_reply_targets_actual_private_recipient_and_late_event_retains_owner(monkeypatch):
    import cooper_bot.commands.commands as commands
    monkeypatch.setattr(commands, "_claim_recent_reply", lambda _: True)
    service = _service()
    api = OneBotAPI(None, Mock(), http_base="http://localhost", on_send_confirmed=service.observe_send_ack)
    api._call_http = AsyncMock(return_value={"status": "ok", "retcode": 0, "data": {"message_id": 501}})
    ctx = SimpleNamespace(scene="group", group_id=20001, user_id=10001, _ai_chat_context_aisvc=service)
    logsvc = SimpleNamespace(log=Mock(), log_out=Mock())
    assert await commands.reply(api, ctx, "private result", logsvc, force_private_user_id=10001)
    assert service._load_active_chat_history("group:20001") == []
    assert service.find_chat_message_by_msg_id("private:10001", "501")["_owner_user_id"] == 10001
    api._call_http.return_value = {"status": "ok", "retcode": 0, "data": {}}
    assert await commands.reply(api, ctx, "late private result", logsvc, force_private_user_id=10001)
    assert len(service._load_active_chat_history("private:10001")) == 1
    service.observe_onebot_event(event(kind="private", post="message_sent", user=90001, target_id=10001, mid="502", message="late private result"))
    assert service.find_chat_message_by_msg_id("private:10001", "502")["_owner_user_id"] == 10001
    assert service._load_active_chat_history("private:90001") == []
