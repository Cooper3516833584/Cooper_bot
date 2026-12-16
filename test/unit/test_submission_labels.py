import sqlite3
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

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
