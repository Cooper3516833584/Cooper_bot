import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from cooper_bot.core import config
from cooper_bot.modules.calendar.topic_reminder import TopicReminderService, TZ, render_reports


def stamp(text):
    return int(datetime.fromisoformat(text).replace(tzinfo=TZ).timestamp() * 1000)


def row(mid="r1", *, owner="甲", participants=(), project="2026-11-01", close=None,
        status="进行中", creator="部长甲", created="2026-11-06"):
    return {"record_id": mid, "fields": {
        "负责人": [{"name": owner}], "参与人": [{"name": n} for n in participants],
        "立项日期": stamp(project) if project else None,
        "结项日期": stamp(close) if close else None, "完成状态": status},
        "created_by": {"name": creator}, "created_time": stamp(created)}


@pytest.mark.parametrize("status", ["已送审待发布", "已发布"])
def test_monthly_ownership_is_union_and_completion_can_be_from_old_project(status):
    records = [row(participants=("乙", "甲")),
               row("r2", owner="丙", project="2026-10-01", close="2026-11-03", status=status)]
    monthly, _, _ = render_reports(records, datetime(2026, 11, 15, 22, 50, tzinfo=TZ),
                                ["甲", "乙", "丙", "丁"], ["部长甲"])
    assert "当月尚未立项成员：丙、丁" in monthly
    assert "本月尚未完成选题成员：甲、乙、丁" in monthly
    assert "[CQ:" not in monthly


@pytest.mark.parametrize("day,visible", [(1, False), (14, False), (15, True), (30, True)])
def test_completion_list_starts_on_fifteenth(day, visible):
    monthly, _, totals = render_reports([], datetime(2026, 11, day, 22, 50, tzinfo=TZ), ["甲"], ["部长甲"])
    assert ("本月尚未完成" in monthly) is visible
    assert totals == "山下已累计完成选题0个，进行中0个"


@pytest.mark.parametrize("status", ["已送审待发布", "已发布"])
def test_only_completed_in_current_month_counts_and_missing_date_is_visible(status):
    records = [row(owner="甲", close="2026-10-31", status=status),
               row("r2", owner="乙", close="2026-11-02", status="进行中"),
               row("r3", owner="丙", close="2026-11-16", status=status),
               row("r4", owner="丁", status=status)]
    monthly, _, _ = render_reports(records, datetime(2026, 11, 15, 22, 50, tzinfo=TZ),
                                ["甲", "乙", "丙", "丁"], ["部长甲"])
    assert "本月尚未完成选题成员：甲、乙、丙、丁" in monthly
    assert any(line.endswith("缺少结项日期，未计入对应统计：丁") for line in monthly.splitlines())


def test_month_reset_and_empty_lists():
    records = [row(project="2026-11-30", close="2026-12-01", status="已送审待发布")]
    monthly, _, _ = render_reports(records, datetime(2026, 12, 15, 22, 50, tzinfo=TZ), ["甲"], ["部长甲"])
    assert "当月尚未立项成员：甲" in monthly
    assert "本月尚未完成选题成员：无" in monthly
    monthly, _, _ = render_reports([row(close="2026-11-02", status="已发布")],
                                datetime(2026, 11, 15, 22, 50, tzinfo=TZ), ["甲"], ["部长甲"])
    assert "当月尚未立项成员：无" in monthly
    assert "本月尚未完成选题成员：无" in monthly


def test_ministers_use_actual_creator_and_three_calendar_days_in_shanghai():
    now = datetime(2026, 11, 8, 14, 50, tzinfo=timezone.utc)
    records = [row(created="2026-11-05T23:59:59"), row("r2", created="2026-11-06T00:00:00"),
               row("r3", created="2026-11-08T22:50:00", project="2026-10-01", owner="别人"),
               row("r4", created="2026-11-08T22:50:01"),
               row("r5", owner="部长乙", creator="别人", created="2026-11-07")]
    _, minister, _ = render_reports(records, now, ["甲"], ["部长甲", "部长乙"])
    assert "部长甲：2篇\n部长乙：0篇" in minister
    assert "2026年11月06日—2026年11月08日 22:50" in minister


@pytest.fixture
def reminder(tmp_path, monkeypatch):
    cfg = {"enabled": True, "admin_only": True, "group_id": 20001,
           "app_token": "testapp", "table_id": "testtable", "members": ["甲"], "ministers": ["部长甲"]}
    path = tmp_path / "config.json"
    path.write_text(json.dumps(cfg), encoding="utf-8")
    service = TopicReminderService(Mock(), config_path=path, state_path=tmp_path / "state.json")
    service.fetch_records = AsyncMock(return_value=[row()])
    monkeypatch.setattr(config, "ADMIN_USERS", {900001})
    return service, cfg


def api_with(response=None):
    if response is None:
        response = {"status": "ok", "retcode": 0, "data": {"message_id": 1}}
    return SimpleNamespace(send_private_msg=AsyncMock(return_value=response), send_group_msg=AsyncMock())


async def test_admin_only_three_messages_and_dedup_survives_restart(reminder):
    service, cfg = reminder
    api = api_with()
    now = datetime(2026, 11, 8, 22, 49, tzinfo=TZ)
    await service.check_once(api, now)
    service.fetch_records.assert_not_awaited()
    now += timedelta(minutes=1)
    await service.check_once(api, now)
    assert api.send_private_msg.await_count == 3
    assert all(call.args[0] == 900001 for call in api.send_private_msg.await_args_list)
    assert api.send_private_msg.await_args.args[1] == "山下已累计完成选题0个，进行中1个"
    api.send_group_msg.assert_not_called()
    restarted = TopicReminderService(Mock(), config_path=service.config_path, state_path=service.state_path)
    restarted.fetch_records = AsyncMock(side_effect=AssertionError("already prepared"))
    await restarted.check_once(api, now)
    assert api.send_private_msg.await_count == 3


async def test_disabled_and_missing_admin_never_fall_back_to_group(reminder, monkeypatch):
    service, cfg = reminder
    api = api_with()
    now = datetime(2026, 11, 8, 22, 50, tzinfo=TZ)
    cfg["enabled"] = False
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    await service.check_once(api, now)
    cfg["enabled"] = True
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    monkeypatch.setattr(config, "ADMIN_USERS", set())
    with pytest.raises(ValueError):
        await service.check_once(api, now)
    api.send_private_msg.assert_not_called()
    api.send_group_msg.assert_not_called()
    service.fetch_records.assert_not_awaited()


async def test_group_delivery_requires_explicit_configuration(reminder):
    service, cfg = reminder
    cfg["admin_only"] = False
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    service.fetch_records.return_value = [
        row("published", owner="其他成员", project="2026-10-01", close="2026-10-31", status="已发布"),
        row("pending", status="已送审待发布"),
        row("active", participants=("甲", "乙")),
        row("archived", status="归档"),
    ]
    api = api_with()
    api.send_group_msg.return_value = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}
    await service.check_once(api, datetime(2026, 11, 8, 22, 50, tzinfo=TZ))
    assert api.send_group_msg.await_count == 3
    assert all(c.args[0] == 20001 for c in api.send_group_msg.await_args_list)
    calls = api.send_group_msg.await_args_list
    assert "每日选题进度播报" in calls[0].args[1]
    assert "部长选题创建统计" in calls[1].args[1]
    assert "山下已累计完成选题" not in calls[1].args[1]
    assert calls[2].args[1] == "山下已累计完成选题2个，进行中1个"
    service.fetch_records.assert_awaited_once()
    api.send_private_msg.assert_not_called()


@pytest.mark.parametrize("day", [15, 16])
async def test_group_mentions_pending_members_from_day_sixteen(reminder, day):
    service, cfg = reminder
    cfg.update(admin_only=False, members=["甲", "乙", "丙"], member_qq={"甲": 10001, "乙": 10002})
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    now = datetime(2026, 11, day, 22, 50, tzinfo=TZ)
    day_key = now.date().isoformat()
    messages = render_reports([row(owner="乙")], now, cfg["members"], cfg["ministers"])[:2]
    service._save({day_key: {"messages": messages, "deliveries": {}}})
    api = api_with()
    api.send_group_msg.return_value = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}

    await service.check_once(api, now)
    await service.check_once(api, now)

    calls = api.send_group_msg.await_args_list
    assert len(calls) == 2
    monthly = calls[0].args[1]
    if day == 15:
        assert monthly == messages[0]
        assert "本月尚未完成选题成员：甲、乙、丙" in monthly
        assert "[CQ:at" not in monthly
    else:
        assert "当月尚未立项成员：[CQ:at,qq=10001]、丙" in monthly
        assert "本月尚未完成选题成员：[CQ:at,qq=10001]、[CQ:at,qq=10002]、丙" in monthly
    assert calls[1].args[1] == messages[1]
    assert service._load(service.state_path)[day_key]["messages"] == messages
    service.fetch_records.assert_not_awaited()


async def test_group_review_alert_lists_new_pending_topics_once(reminder):
    service, cfg = reminder
    cfg.update(admin_only=False, review_reminder_qq={"scheduler": 10001, "table_editor": 10002})
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    api = api_with()
    api.send_group_msg.return_value = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}
    first = datetime(2026, 11, 8, 22, 50, tzinfo=TZ)
    old = row("reviewed", status="已送审待发布")
    in_progress = row("changing")
    service.fetch_records.return_value = [old, in_progress]
    await service.check_once(api, first)
    assert "请安排发布档期" not in api.send_group_msg.await_args_list[0].args[1]

    changed = row("changing", status="已送审待发布")
    changed["fields"]["选题名称"] = [{"text": "转入待发布"}, {"text": "[CQ:at,qq=all]"}]
    added = row("new", status="已送审待发布")
    added["fields"]["选题名称"] = "新增选题"
    service.fetch_records.return_value = [row("reviewed", status="已发布"), changed, added]
    second = first + timedelta(days=1)
    await service.check_once(api, second)
    await service.check_once(api, second)

    calls = api.send_group_msg.await_args_list
    assert len(calls) == 6
    alert = calls[3].args[1]
    assert "新增2条「已送审待发布」选题" in alert
    assert "[CQ:at,qq=10001] 请安排发布档期" in alert
    assert "[CQ:at,qq=10002] 请更新表格状态" in alert
    assert "转入待发布&#91;CQ:at,qq=all&#93;" in alert
    assert "· 新增选题" in alert
    assert "[CQ:at,qq=all]" not in alert

    restarted = TopicReminderService(Mock(), config_path=service.config_path, state_path=service.state_path)
    restarted.fetch_records = service.fetch_records
    await restarted.check_once(api, second)
    await restarted.check_once(api, second + timedelta(days=1))
    assert api.send_group_msg.await_count == 9
    assert "请安排发布档期" not in api.send_group_msg.await_args_list[6].args[1]
    assert service.fetch_records.await_count == 3


async def test_enable_review_after_same_day_reports_uses_current_table_as_baseline(reminder):
    service, cfg = reminder
    cfg.update(admin_only=False)
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    api = api_with()
    api.send_group_msg.return_value = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}
    now = datetime(2026, 11, 8, 22, 50, tzinfo=TZ)
    await service.check_once(api, now)

    cfg["review_reminder_qq"] = {"scheduler": 10001, "table_editor": 10002}
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    service.fetch_records.return_value = [row("reviewed", status="已送审待发布")]
    await service.check_once(api, now)
    day = service._load(service.state_path)[now.date().isoformat()]
    assert day["review"]["pending_ids"] == ["reviewed"]
    assert day["review"]["new_count"] == 0
    assert api.send_group_msg.await_count == 3


@pytest.mark.parametrize("uncertain", [False, True])
async def test_review_alert_uses_delivery_state_after_reconnect(reminder, uncertain):
    service, cfg = reminder
    cfg.update(admin_only=False, review_reminder_qq={"scheduler": 10001, "table_editor": 10002})
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    api = api_with()
    ok = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}
    missed = None if uncertain else {"status": "failed", "retcode": 100}
    api.send_group_msg.side_effect = [ok, ok, ok, missed, ok, ok, ok]
    first = datetime(2026, 11, 8, 22, 50, tzinfo=TZ)
    await service.check_once(api, first)

    service.fetch_records.return_value = [row(status="已送审待发布")]
    await service.check_once(api, first + timedelta(days=1))
    await service.check_once(api, first + timedelta(days=2))
    review_messages = [call.args[1] for call in api.send_group_msg.await_args_list
                       if "请安排发布档期" in call.args[1]]
    assert len(review_messages) == (1 if uncertain else 2)


async def test_prepared_review_alert_stays_in_original_group(reminder):
    service, cfg = reminder
    cfg.update(admin_only=False, review_reminder_qq={"scheduler": 10001, "table_editor": 10002})
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    api = api_with()
    ok = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}
    api.send_group_msg.side_effect = [ok, ok, ok, {"status": "failed", "retcode": 100}]
    first = datetime(2026, 11, 8, 22, 50, tzinfo=TZ)
    await service.check_once(api, first)
    service.fetch_records.return_value = [row(status="已送审待发布")]
    second = first + timedelta(days=1)
    await service.check_once(api, second)
    assert "请安排发布档期" in api.send_group_msg.await_args_list[-1].args[1]

    cfg["admin_only"] = True
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    await service.check_once(api, second)
    assert api.send_private_msg.await_count == 3
    assert all("请安排发布档期" not in call.args[1] for call in api.send_private_msg.await_args_list)


@pytest.mark.parametrize("result", [None, {"status": "ok", "retcode": 0, "data": {}}])
async def test_uncertain_send_is_never_automatically_duplicated(reminder, result):
    service, _ = reminder
    api = api_with()
    ok = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}
    api.send_private_msg.side_effect = [result, ok, ok]
    now = datetime(2026, 11, 8, 22, 50, tzinfo=TZ)
    await service.check_once(api, now)
    await service.check_once(api, now)
    await service.check_once(api, now)
    assert api.send_private_msg.await_count == 3


@pytest.mark.parametrize("part", [1, 2])
async def test_rejected_message_retries_only_that_part(reminder, part):
    service, _ = reminder
    api = api_with()
    ok = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}
    api.send_private_msg.side_effect = [ok] * part + [{"status": "failed", "retcode": 100}] + [ok] * (3 - part)
    now = datetime(2026, 11, 8, 22, 50, tzinfo=TZ)
    await service.check_once(api, now)
    await service.check_once(api, now)
    calls = api.send_private_msg.await_args_list
    assert len(calls) == 4 and calls[part] == calls[part + 1] and calls[part - 1] != calls[part]


async def test_bad_data_or_api_failure_does_not_send_zero_count_reports(reminder):
    service, _ = reminder
    api = api_with()
    now = datetime(2026, 11, 8, 22, 50, tzinfo=TZ)
    for bad in (RuntimeError("no access"), [{"record_id": "bad", "fields": {}}]):
        service.fetch_records.side_effect = bad if isinstance(bad, Exception) else None
        service.fetch_records.return_value = bad
        with pytest.raises((ValueError, RuntimeError)):
            await service.check_once(api, now)
    api.send_private_msg.assert_not_called()
    assert not service.state_path.exists()


async def test_next_month_generates_new_snapshot(reminder):
    service, _ = reminder
    api = api_with()
    await service.check_once(api, datetime(2026, 11, 30, 22, 50, tzinfo=TZ))
    await service.check_once(api, datetime(2026, 12, 1, 22, 50, tzinfo=TZ))
    assert service.fetch_records.await_count == 2
    assert api.send_private_msg.await_count == 6
    assert "本月尚未完成" not in api.send_private_msg.await_args_list[3].args[1]


@pytest.mark.parametrize("review_enabled", [False, True])
async def test_feishu_pagination_is_complete_deduplicated_and_readonly(reminder, monkeypatch, review_enabled):
    service, cfg = reminder
    if review_enabled:
        cfg.update(admin_only=False, review_reminder_qq={"scheduler": 10001, "table_editor": 10002})
    service.fetch_records = TopicReminderService.fetch_records.__get__(service)
    monkeypatch.setattr("cooper_bot.modules.calendar.topic_reminder.load_feishu_credentials",
                        lambda _: {"APP_ID": "test", "APP_SECRET": "secret"})
    service._request = AsyncMock(side_effect=[
        {"code": 0, "tenant_access_token": "testtoken"},
        {"code": 0, "data": {"items": [row()], "has_more": True, "page_token": "next/+"}},
        {"code": 0, "data": {"items": [row(), row("r2")], "has_more": False}},
    ])
    assert len(await service.fetch_records(cfg)) == 2
    calls = service._request.await_args_list
    assert "page_token=next%2F%2B" in calls[2].args[1]
    assert all("records/search?" in c.args[1] and c.args[2]["automatic_fields"] is True for c in calls[1:])
    assert all(("选题名称" in c.args[2]["field_names"]) is review_enabled for c in calls[1:])


async def test_broken_pagination_and_api_error_fail_closed(reminder, monkeypatch):
    service, cfg = reminder
    service.fetch_records = TopicReminderService.fetch_records.__get__(service)
    monkeypatch.setattr("cooper_bot.modules.calendar.topic_reminder.load_feishu_credentials",
                        lambda _: {"APP_ID": "test", "APP_SECRET": "secret"})
    service._request = AsyncMock(side_effect=[{"tenant_access_token": "token"},
                                            {"data": {"items": [], "has_more": True}}])
    with pytest.raises(ValueError, match="pagination"):
        await service.fetch_records(cfg)

    response = SimpleNamespace(raise_for_status=Mock(), json=AsyncMock(return_value={"code": 999, "msg": "secret"}))
    context = AsyncMock()
    context.__aenter__.return_value = response
    with pytest.raises(RuntimeError, match="^feishu topic request failed$"):
        await TopicReminderService._request(SimpleNamespace(post=Mock(return_value=context)), "test", {})


async def test_cancelled_send_stays_claimed(reminder):
    service, _ = reminder
    api = api_with()
    api.send_private_msg.side_effect = asyncio.CancelledError
    now = datetime(2026, 11, 8, 22, 50, tzinfo=TZ)
    with pytest.raises(asyncio.CancelledError):
        await service.check_once(api, now)
    api.send_private_msg.side_effect = None
    await service.check_once(api, now)
    assert api.send_private_msg.await_count == 3


def test_minister_labels_only_change_display_name():
    records = [row(creator="魔法小鼠", created="2026-11-07")]
    _, minister, _ = render_reports(records, datetime(2026, 11, 8, 22, 50, tzinfo=TZ),
                                    ["甲"], ["魔法小鼠", "当归"],
                                    minister_labels={"魔法小鼠": "小鼠"})
    assert "小鼠：1篇" in minister
    assert "魔法小鼠" not in minister


async def test_mentions_fall_back_to_config_when_member_list_unavailable(reminder):
    service, cfg = reminder
    cfg.update(admin_only=False, members=["甲", "乙"], member_qq={"甲": 10001, "乙": 10003},
               review_reminder_qq={"scheduler": 10001, "table_editor": 10002},
               verify_mentions_in_group=True)
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    api = api_with()
    api.get_group_member_list = AsyncMock(return_value=None)
    api.send_group_msg.return_value = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}
    first_day = datetime(2026, 11, 16, 22, 50, tzinfo=TZ)
    service.fetch_records.return_value = [row("base", status="进行中", owner="乙")]
    await service.check_once(api, first_day)
    service.fetch_records.return_value = [row("base", status="进行中", owner="乙"),
                                          row("new", status="已送审待发布", owner="乙")]
    await service.check_once(api, first_day + timedelta(days=1))
    first = api.send_group_msg.await_args_list[3].args[1]
    assert "当月尚未立项成员：[CQ:at,qq=10001]" in first
    assert "本月尚未完成选题成员：[CQ:at,qq=10001]、[CQ:at,qq=10003]" in first
    assert "[CQ:at,qq=10001] 请安排发布档期" in first
    assert "[CQ:at,qq=10002] 请更新表格状态" in first


async def test_mentions_use_verified_group_members_when_member_list_available(reminder):
    service, cfg = reminder
    cfg.update(admin_only=False, members=["甲", "乙"], member_qq={"甲": 10001, "乙": 10003},
               review_reminder_qq={"scheduler": 10001, "table_editor": 10002},
               verify_mentions_in_group=True)
    service.config_path.write_text(json.dumps(cfg), encoding="utf-8")
    api = api_with()
    api.get_group_member_list = AsyncMock(
        return_value={"status": "ok", "retcode": 0, "data": [{"user_id": 10001}, {"user_id": 10002}]})
    api.send_group_msg.return_value = {"status": "ok", "retcode": 0, "data": {"message_id": 2}}
    first_day = datetime(2026, 11, 16, 22, 50, tzinfo=TZ)
    service.fetch_records.return_value = [row("base", status="进行中", owner="乙")]
    await service.check_once(api, first_day)
    service.fetch_records.return_value = [row("base", status="进行中", owner="乙"),
                                          row("new", status="已送审待发布", owner="乙")]
    await service.check_once(api, first_day + timedelta(days=1))
    first = api.send_group_msg.await_args_list[3].args[1]
    assert "本月尚未完成选题成员：[CQ:at,qq=10001]、乙" in first
    assert "[CQ:at,qq=10003]" not in first
    assert "[CQ:at,qq=10002] 请更新表格状态" in first
