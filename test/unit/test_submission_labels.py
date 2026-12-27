import json
import sqlite3
from contextlib import closing
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from cooper_bot.modules.calendar.submission_followup import (
    Followup, SubmissionFollowupService, _draft_evidence, _matches_draft,
)
from cooper_bot.modules.calendar.submission_labels import SUBMISSION_LABEL_GROUP_ID, SubmissionLabelService


GROUP = SUBMISSION_LABEL_GROUP_ID
BOT = 11


def event(mid, text, *, sender=22, seq=20, group=GROUP):
    return {"post_type": "message", "message_type": "group", "self_id": BOT, "user_id": sender,
            "group_id": group, "message_id": mid, "time": 1000, "real_seq": seq, "message": text}


def rows(path, query):
    with closing(sqlite3.connect(path)) as database:
        return database.execute(query).fetchall()


def ack(mid=None):
    return {"status": "ok", "retcode": 0, "data": {"message_id": mid}}


async def test_labels_persist_after_restart_and_any_member_can_change_current_choice(tmp_path):
    path = tmp_path / "labels.sqlite3"
    service = SubmissionLabelService(Mock(), db_path=path)
    api = SimpleNamespace(send_group_msg=AsyncMock(side_effect=[ack(101), ack(102)]), call=AsyncMock(side_effect=[
        {"status": "ok", "retcode": 0, "data": event(101, "", sender=BOT, seq=10)},
        {"status": "ok", "retcode": 0, "data": event(102, "", sender=BOT, seq=14)},
    ]))
    await service.publish(api, BOT, 50, "【疑似投稿】第一条\n正文")
    await service.publish(api, BOT, 50, "【疑似投稿】第二条\n正文")
    assert api.send_group_msg.await_args_list[0].args == (GROUP, [{
        "type": "text", "data": {"text": ("【疑似投稿】第一条\n正文\n\n\n1 发QQ\n2 不发\n3 可发可不发偏发\n"
                                          "4 可发可不发偏不发\n5 发QQ+小红书\n6 发QQ+微信\n7 QQ+微信+小红书")},
    }])

    async def confirm(group, reply):
        assert group == GROUP
        assert rows(path, "SELECT COUNT(*) FROM submission_labels") == [(api.send_group_msg.await_count,)]
        return ack()

    api.send_group_msg = AsyncMock(side_effect=confirm)
    service = SubmissionLabelService(Mock(), db_path=path)
    await service.observe_event(api, event(201, " 1 ", seq=21))
    await service.observe_event(api, event(202, "[CQ:reply,id=101][CQ:at,qq=11] 3", seq=22))
    await service.observe_event(api, event(203, [
        {"type": "reply", "data": {"id": "101"}}, {"type": "text", "data": {"text": "6"}},
    ], sender=23, seq=23))
    latest_vote = event(204, "[CQ:reply,id=102] 7", sender=23, seq=24)
    await service.observe_event(api, latest_vote)
    await service.observe_event(api, latest_vote)

    assert [(call.args[1][0]["data"]["id"], call.args[1][1]["data"]["text"])
            for call in api.send_group_msg.await_args_list] == [
        ("102", "已标记为：【发QQ】"), ("101", "已标记为：【可发可不发偏发】"),
        ("101", "已标记为：【发QQ+微信】"), ("102", "已标记为：【QQ+微信+小红书】"),
    ]
    assert rows(path, "SELECT user_id, choice FROM submission_labels ORDER BY id") == [(22, 1), (22, 3), (23, 6), (23, 7)]
    assert rows(path, "SELECT user_id, choice FROM current_submission_labels ORDER BY mirror_id") == [(23, 6), (23, 7)]


    api.send_group_msg.reset_mock(side_effect=True)
    api.send_group_msg.return_value = ack()
    for mid, body in enumerate(("[CQ:reply,id=999]2", "[CQ:reply,seq=40]3", "7 有补充", "8", "[CQ:at,qq=11] 1"), 210):
        await service.observe_event(api, event(mid, body))
    await service.observe_event(api, event(221, "3", sender=BOT))
    await service.observe_event(api, event(222, "3", group=99))
    api.send_group_msg.assert_not_awaited()

    await service.observe_event(api, event(231, "2", sender=24, seq=13))
    assert api.send_group_msg.await_args.args[1][0]["data"]["id"] == "101"
    # The delayed vote precedes the latest label for the first alert in QQ order.
    assert rows(path, "SELECT user_id, choice FROM current_submission_labels ORDER BY mirror_id") == [(23, 6), (23, 7)]


async def test_recorded_short_draft_stops_qq_escalation_for_matching_event_clue(tmp_path):
    labels = SubmissionLabelService(Mock(), db_path=tmp_path / "labels.sqlite3")
    history = SimpleNamespace(fetch=AsyncMock())
    service = SubmissionFollowupService(
        Mock(), labels=labels, duty=SimpleNamespace(group_id=50),
        review=SimpleNamespace(notify_users=(31, 32, 33)), history=history,
        config={"wechat_confirmation": "已修改", "wechat_reminder_qq": [41, 42], "xiaohongshu_reminder_qq": 43},
        roster={"anchor_monday": "2026-12-21", "anchor_editor": "甲",
                "rotation": [{"name": "甲", "qq": 51}, {"name": "乙", "qq": 52}, {"name": "丙", "qq": 53}]},
    )
    labels.followup = service
    source = {"title": "华中科技大学‘森林之声’新年音乐会现场", "trigger": "101", "source": "101",
              "stamp": 1000, "links": [], "summary": "现场照片显示演出气氛热烈。"}
    job = Followup(1, 0, BOT, source, {"marked_at": 1100, "editors": [22], "choice": 7})
    await service.record_review(BOT, "301", (22, 1300, None), ["#快讯# 2027年华中科技大学‘森林之声’新年音乐会正在举行。"])

    api = SimpleNamespace(send_group_msg=AsyncMock())
    assert await service._check_qq(api, job, date(2026, 12, 27), 3501)
    assert job.state["qq"] == ["301", 1300]
    history.fetch.assert_not_awaited()
    api.send_group_msg.assert_not_awaited()

    assert not _matches_draft(source, _draft_evidence(None, ["#快讯# 华中科技大学‘城市之声’新年音乐会正在举行。"]))
    later_reference = "活动由校学生会组织，现场设置多个展区，包括社团年度展、校园作品展和志愿成果展示。相关回顾见华中科技大学‘森林之声’新年音乐会。"
    assert not _matches_draft(source, _draft_evidence(None, [later_reference]))


@pytest.mark.parametrize("decision", ["match", "invalid_quote", "different_event"])
async def test_qq_escalation_checks_rewritten_draft_from_another_editor(decision):
    service = SubmissionFollowupService.__new__(SubmissionFollowupService)
    service.log = Mock()
    known_title = "华中科技大学森林之声新年音乐会将于12月27日在光谷体育馆举行"
    draft = "森林之声2027新年音乐会场地正于光谷体育馆布置中"
    result = {"match": 1, "clue_quote": known_title,
              "draft_quote": draft if decision == "match" else "稿件中的引文并未出现在原文"}
    if decision == "different_event":
        result = {"match": None}
    model = AsyncMock(return_value=result)
    service.review = SimpleNamespace(_model=model, has_pending_draft=Mock(return_value=False))
    evidence = _draft_evidence(None, [draft])
    service._db = AsyncMock(return_value=[("301", 1300, 24, json.dumps(evidence))])
    service._history = AsyncMock(return_value=([], True))
    service._save = AsyncMock(return_value=True)
    service._send = AsyncMock(return_value=True)
    service.chiefs = (31, 32, 33)
    source = {"title": known_title, "trigger": "101", "source": "101", "stamp": 1000, "links": [], "summary": ""}
    job = Followup(1, 0, BOT, source, {"marked_at": 1100, "editors": [22], "tomorrow": [], "choice": 7})
    assert not _matches_draft(source, evidence)

    api = SimpleNamespace(send_group_msg=AsyncMock())
    assert await service._check_qq(api, job, date(2026, 12, 27), 3501) is (decision == "match")
    model.assert_awaited_once()
    assert model.await_args.args[1]["drafts"] == [{"id": 1, "texts": [draft]}]
    if decision == "match":
        assert job.state["qq"] == ["301", 1300]
    elif decision == "invalid_quote":
        assert "qq" not in job.state
        service._save.assert_awaited_once_with(job, 3531)
    if decision == "different_event":
        service._send.assert_awaited_once_with(api, job, "qq.3", service.chiefs, "【QQ】编辑未响应", "101")
    else:
        service._send.assert_not_awaited()
    api.send_group_msg.assert_not_awaited()
