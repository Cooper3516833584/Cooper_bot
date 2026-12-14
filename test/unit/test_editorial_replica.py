import asyncio
import json
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest

import client
from cooper_bot.core import config
from cooper_bot.modules.calendar.editor_duty import EditorDutyService
from cooper_bot.modules.calendar.group_speech import GROUP_ID, GroupSpeechService
from cooper_bot.modules.calendar.submission import SubmissionService
from cooper_bot.modules.calendar.topic_reminder import TZ, TopicReminderService


REPLICA = 10101


def ok(data):
    return {"status": "ok", "retcode": 0, "data": data}


def event(group, user_id=10):
    return {"post_type": "message", "message_type": "group", "group_id": group, "self_id": 5,
            "time": 100, "user_id": user_id, "message_id": 44, "message": "正文"}


async def test_replica_has_its_own_speech_database_and_counts_matching_group_only(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATABASES_DIR", tmp_path)
    original = GroupSpeechService(Mock())
    other = GroupSpeechService(Mock(), group_id=REPLICA)
    for service in (original, other):
        await service.observe_event(event(GROUP_ID, 50))
        await service.observe_event(event(REPLICA, 60))
    assert original.db_path.name == "group_speech.sqlite3"
    assert other.db_path != original.db_path

    def users(conn):
        return conn.execute("SELECT user_id FROM messages").fetchall()

    assert await original._db(users) == [(50,)]
    assert await other._db(users) == [(60,)]


async def test_replica_uses_source_duty_cards_and_only_selects_its_own_members(tmp_path):
    settings = tmp_path / "duty.json"
    settings.write_text(json.dumps({
        "enabled": True, "group_id": GROUP_ID, "publisher_id": 21, "odd_week_monday": "2026-10-12",
    }), encoding="utf-8")
    other = EditorDutyService(
        Mock(), config_path=settings, state_path=tmp_path / "duty-replica.json",
        group_id=REPLICA, roster_group_id=GROUP_ID,
    )
    api = SimpleNamespace(get_group_member_list=AsyncMock(side_effect=[
        ok([{"user_id": 10, "card": "新群名片"}, {"user_id": 30, "card": "其他成员"}]),
        ok([{"user_id": 10, "card": "QQ周二S-甲"}, {"user_id": 20, "card": "QQ周二S-乙"}]),
    ]))
    assert await other.editors_on_duty(api, date(2026, 10, 20)) == {10}
    assert api.get_group_member_list.await_args_list == [call(REPLICA), call(GROUP_ID)]
    assert json.loads(settings.read_text(encoding="utf-8"))["group_id"] == GROUP_ID


async def test_replica_submissions_send_with_target_context_and_isolated_duplicate_prefix():
    history = SimpleNamespace(store=SimpleNamespace(sent_private_texts=AsyncMock(return_value=())))
    api = SimpleNamespace(send_private_msg=AsyncMock(return_value=ok({})))
    sources = [
        SubmissionService(Mock(), editor_duty=SimpleNamespace(
            group_id=group, submission_delivery="editors", editors_on_duty=AsyncMock(return_value={11}),
        ), history=history, gateway=None, vision=None, group_id=group,
            submission_tag=f"【疑似投稿·群{group}】" if group == REPLICA else "【疑似投稿】")
        for group in (GROUP_ID, REPLICA)
    ]
    for service in sources:
        service._search_addendum = AsyncMock(return_value=None)
        assert await service._send(api, 5, "同一条线索", "正文", [], set())

    writes = api.send_private_msg.await_args_list
    assert [item.kwargs.get("group_id") for item in writes] == [GROUP_ID, REPLICA]
    assert writes[0].args[1].startswith("【疑似投稿】")
    assert writes[1].args[1].startswith(f"【疑似投稿·群{REPLICA}】")
    keys = [item.args[1] for item in history.store.sent_private_texts.await_args_list]
    assert keys == ["【疑似投稿】", f"【疑似投稿·群{REPLICA}】"]


async def test_moved_primary_group_submission_prefix_has_no_group_number():
    history = SimpleNamespace(store=SimpleNamespace(sent_private_texts=AsyncMock(return_value=())))
    api = SimpleNamespace(send_private_msg=AsyncMock(return_value=ok({})))
    service = SubmissionService(Mock(), editor_duty=SimpleNamespace(
        group_id=20202, submission_delivery="editors", editors_on_duty=AsyncMock(return_value={11}),
    ), history=history, gateway=None, vision=None, group_id=20202)
    service._search_addendum = AsyncMock(return_value=None)

    assert await service._send(api, 5, "同一条线索", "正文", [], set())
    header = api.send_private_msg.await_args.args[1].split("\n")[0]
    assert header == "【疑似投稿】同一条线索"


@pytest.mark.parametrize("replica_routing", [True, False])
async def test_replica_topic_reminder_targets_its_group_and_filters_absent_mentions(tmp_path, replica_routing):
    cfg = tmp_path / "topics.json"
    state = tmp_path / "state-replica.json"
    cfg.write_text(json.dumps({
        "enabled": True, "admin_only": False, "group_id": GROUP_ID if replica_routing else REPLICA,
        "verify_mentions_in_group": not replica_routing, "member_qq": {"甲": 10, "乙": 20}, "review_reminder_qq": {"scheduler": 10, "table_editor": 20},
        "app_token": "mock-app", "table_id": "mock-table",
    }), encoding="utf-8")
    state.write_text(json.dumps({"2026-12-20": {
        "messages": ["⚠️ 当月尚未立项成员：甲、乙"], "deliveries": {},
        "review": {"source": [REPLICA, "mock-app", "mock-table"], "new_count": 1, "titles": ["草稿"]},
    }}), encoding="utf-8")
    service = TopicReminderService(
        Mock(), config_path=cfg, state_path=state, replica_group_id=REPLICA if replica_routing else None,
    )
    api = SimpleNamespace(
        get_group_member_list=AsyncMock(return_value=ok([{"user_id": 10}])),
        send_group_msg=AsyncMock(return_value=ok({"message_id": 1})),
    )

    await service.check_once(api, datetime(2026, 12, 20, 22, 50, tzinfo=TZ))

    sent_group, text = api.send_group_msg.await_args.args
    assert sent_group == REPLICA
    assert "[CQ:at,qq=10]、乙" in text and "[CQ:at,qq=20]" not in text
    assert "请选题表编辑更新表格状态" in text and "草稿" in text
    assert json.loads(cfg.read_text(encoding="utf-8"))["group_id"] == (GROUP_ID if replica_routing else REPLICA)


async def test_moved_editor_schedule_survives_old_group_disablement(tmp_path, monkeypatch):
    from cooper_bot.modules.calendar import editor_duty

    monkeypatch.setattr(editor_duty, "STATE_DIR", tmp_path)
    settings = tmp_path / "moved-duty.json"
    settings.write_text(json.dumps({
        "enabled": True, "group_id": REPLICA, "publisher_id": 21, "odd_week_monday": "2026-10-12",
        "editor_schedule_cards": {"10": "周二S", "20": "周二S", "30": "周二S"},
    }), encoding="utf-8")
    service = EditorDutyService(Mock(), config_path=settings)
    api = SimpleNamespace(get_group_member_list=AsyncMock(return_value=ok([
        {"user_id": 10, "card": "新群名片"},
        {"user_id": 30, "card": "QQ周三S"},
    ])))

    assert await service.editors_on_duty(api, date(2026, 10, 20)) == {10}
    assert await service.editors_on_duty(api, date(2026, 10, 21)) == {30}
    assert api.get_group_member_list.await_args_list == [call(REPLICA), call(REPLICA)]
    assert service.state_path == tmp_path / "editor_duty" / f"{REPLICA}.json"


@pytest.mark.parametrize("moved", [False, True])
async def test_client_routes_each_editorial_service_to_its_own_group(monkeypatch, moved):
    def group_services(group):
        async def schedule(_api):
            await asyncio.Event().wait()

        return SimpleNamespace(
            group_id=group,
            speech=SimpleNamespace(group_id=group, scheduler_loop=schedule, observe_event=AsyncMock()),
            editor_duty=SimpleNamespace(group_id=group, scheduler_loop=schedule, observe_event=AsyncMock()),
            submission=SimpleNamespace(group_id=group, observe_event=Mock(), on_connect=Mock(), close=AsyncMock()),
            topics=SimpleNamespace(scheduler_loop=schedule),
        )

    original, replica = group_services(GROUP_ID), group_services(REPLICA)
    primary = replica if moved else original
    api = SimpleNamespace()

    class WS:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def __aiter__(self):
            for group in (GROUP_ID, REPLICA, 20202):
                yield json.dumps(event(group))
            await asyncio.sleep(0)
            raise asyncio.CancelledError

    monkeypatch.setattr(client.websockets, "connect", lambda *args, **kwargs: WS())
    monkeypatch.setattr(client, "OneBotAPI", lambda *args, **kwargs: api)
    monkeypatch.setattr(client, "build_ctx", Mock(return_value=None))
    monkeypatch.setattr(client, "_POST_SYNC_TASK", None)
    scheduler = SimpleNamespace(scheduler_loop=replica.topics.scheduler_loop)
    aisvc = SimpleNamespace(
        load_kimi_capability_cache=AsyncMock(return_value=SimpleNamespace(public_forbidden_tools_blocked=True)),
        bootstrap_sync=AsyncMock(), bootstrap_post_startup_sync=AsyncMock(),
    )
    with pytest.raises(asyncio.CancelledError):
        await client._run_bot_loop(
            aisvc=aisvc, vision_skill=None, filesvc=SimpleNamespace(build_find_index=lambda: {}),
            state=None, perm=None, handin=scheduler, calendar_service=scheduler, email_notify_service=scheduler,
            speech_service=primary.speech, editor_duty_service=primary.editor_duty,
            submission_service=primary.submission, topic_reminder_service=primary.topics,
            editorial_replicas=() if moved else (replica,),
        )
    await client._POST_SYNC_TASK
    if moved:
        original.speech.observe_event.assert_not_awaited()
        original.editor_duty.observe_event.assert_not_awaited()
        original.submission.observe_event.assert_not_called()
    for item in ((replica,) if moved else (original, replica)):
        item.speech.observe_event.assert_awaited_once_with(event(item.group_id))
        item.editor_duty.observe_event.assert_awaited_once_with(api, event(item.group_id))
        item.submission.observe_event.assert_called_once_with(api, event(item.group_id))
        item.submission.on_connect.assert_called_once()
        item.submission.close.assert_awaited_once()
