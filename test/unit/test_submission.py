import asyncio
import json
import socket
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from cooper_bot.modules.calendar import submission
from cooper_bot.modules.calendar.submission import GROUP_ID, SubmissionService
from cooper_bot.modules.calendar.submission_links import _PublicResolver, _web_url, link_material
from cooper_bot.modules.history.historysvc import HistoryResult


def event(mid, stamp, text="", *, user=11, group=GROUP_ID, segments=()):
    message = [{"type": "text", "data": {"text": text}}] if text else []
    return {"post_type": "message", "message_type": "group", "group_id": group,
            "message_id": mid, "user_id": user, "self_id": 9, "time": stamp,
            "message": message + list(segments)}


IMAGE = {"type": "image", "data": {"file": "test.jpg"}}


@pytest.fixture
def runner():
    duty = SimpleNamespace(group_id=GROUP_ID, submission_delivery="admin",
                           editors_on_duty=AsyncMock(return_value={88}))
    history = SimpleNamespace(fetch=AsyncMock(return_value=HistoryResult(False)))
    gateway = SimpleNamespace(chat=Mock(return_value=json.dumps({
        "suggest": True, "editorial_score": 2, "title": "校园新消息", "summary": "部分教学楼延长晚间开放时间。", "source": 1,
    })))
    vision = SimpleNamespace(ready=True, create_slots_from_event=Mock(return_value=["image"]),
                             resolve_slots=AsyncMock(return_value=[SimpleNamespace(
                                 status="ready", description="截图说明教室开放时间延长",
                             )]))
    svc = SubmissionService(Mock(), editor_duty=duty, history=history, gateway=gateway,
                            vision=vision, admins={99}, delay=0)
    svc.on_connect()
    svc._history_start -= 300
    api = SimpleNamespace(send_private_msg=AsyncMock(return_value={"status": "ok", "retcode": 0}))
    return svc, api


async def finish(svc):
    await asyncio.gather(*tuple(svc._tasks))


@pytest.mark.parametrize("keyword", ["投稿", "投个稿"])
async def test_keyword_waits_and_reads_five_minute_window(runner, keyword):
    svc, api = runner
    svc.delay = 0.02
    stamp = int(time.time()) - 40
    for row in (event(1, stamp - 240, "太早"), event(2, stamp - 239, "教室开放时间有变化"),
                event(3, stamp, keyword), event(4, stamp + 60, "校内资料补充", user=12),
                event(5, stamp + 61, "太晚"), event(6, stamp, "其他群", group=20),
                event(7, stamp, "机器人自己发的投稿", user=9)):
        svc.observe_event(api, row)
    await asyncio.sleep(0)
    svc.gateway.chat.assert_not_called()
    await finish(svc)
    [system, user] = svc.gateway.chat.call_args.args[0]
    payload = json.loads(user["content"])
    assert payload["触发"] == "投稿字眼"
    assert [item["正文"] for item in payload["群消息"]] == ["教室开放时间有变化", keyword, "校内资料补充"]
    assert "不必严肃" in system["content"]
    [(qq, body)] = [call.args for call in api.send_private_msg.await_args_list]
    assert qq == 99
    assert body.splitlines() == ["【疑似投稿】校园新消息", "部分教学楼延长晚间开放时间。"]


async def test_news_keyword_waits_for_group_context_and_keeps_original_media(runner):
    svc, api = runner
    svc.delay = 0.02
    stamp = int(time.time()) - 40
    news = "上午9点58分，江西萍乡一烟花爆竹厂发生爆炸，伤亡情况不明。"
    forward = {"type": "forward", "data": {"content": [{"message": [
        {"type": "text", "data": {"text": "转来的现场信息"}},
    ]}]}}
    for row in (event(1, stamp - 240, "已经超出窗口"), event(2, stamp - 239, "上文", user=12),
                event(3, stamp, news), event(4, stamp + 20, user=13, segments=(forward,)),
                event(5, stamp + 60, "还在等待进一步消息", user=14),
                event(6, stamp + 61, "窗口外的后续"), event(7, stamp + 1, "其他群的警情通报", group=20)):
        svc.observe_event(api, row)
    await asyncio.sleep(0)
    svc.gateway.chat.assert_not_called()
    await finish(svc)
    svc.gateway.chat.assert_called_once()
    payload = json.loads(svc.gateway.chat.call_args.args[0][1]["content"])
    assert payload["触发"] == "资讯关键词" and payload["触发序号"] == 2
    assert [row["正文"] for row in payload["群消息"]] == ["上文", news, "", "还在等待进一步消息"]
    assert "转来的现场信息" in payload["群消息"][2]["其他素材"]
    assert api.send_private_msg.await_args.args[0] == 99


async def test_news_link_uses_one_delayed_review_and_respects_threshold(runner, monkeypatch):
    svc, api = runner
    svc.delay = 0.02
    preview = AsyncMock(return_value="演练通知")
    monkeypatch.setattr(submission, "read_link_preview", preview)
    result = json.loads(svc.gateway.chat.return_value)
    result.update(suggest=False, editorial_score=1)
    svc.gateway.chat.return_value = json.dumps(result)
    svc.observe_event(api, event(1, int(time.time()), "爆炸事故演习 https://example.org/drill"))
    await asyncio.sleep(0)
    preview.assert_not_awaited()
    await finish(svc)
    preview.assert_awaited_once_with("https://example.org/drill")
    svc.gateway.chat.assert_called_once()
    api.send_private_msg.assert_not_awaited()


async def test_link_waits_for_followups_and_preserves_card_preview_and_dedup(runner, monkeypatch):
    svc, api = runner
    svc.delay = 0.02
    fetch = AsyncMock(return_value="本科生院网页正文")
    monkeypatch.setattr(submission, "read_link_preview", fetch)
    stamp = int(time.time()) - 40
    url = "https://ugs.hust.edu.cn/notice.html"
    card = {"type": "json", "data": {"data": json.dumps({"meta": {"news": {
        "title": "晚自习教室延时开放", "desc": "卡片摘要", "jumpUrl": url,
    }}})}}
    svc.observe_event(api, event(1, stamp, segments=(card,)))
    svc.observe_event(api, event(2, stamp + 3, "这条是校内通知"))
    svc.observe_event(api, event(3, stamp + 10, "另一位群友在聊天", user=12))
    reply = {"type": "reply", "data": {"id": "1"}}
    svc.observe_event(api, event(4, stamp + 60, "晚间自习的同学可以关注", user=12, segments=(reply,)))
    svc.observe_event(api, event(5, stamp + 61, "已经超出窗口"))
    await asyncio.sleep(0)
    fetch.assert_not_awaited()
    svc.gateway.chat.assert_not_called()
    await finish(svc)
    svc.observe_event(api, event(6, stamp, url + "。"))
    await finish(svc)
    fetch.assert_awaited_once_with(url)
    svc.gateway.chat.assert_called_once()
    payload = json.loads(svc.gateway.chat.call_args.args[0][1]["content"])
    assert payload["触发"] == "链接"
    assert payload["群消息"][0]["卡片"] == "晚自习教室延时开放 卡片摘要"
    assert payload["群消息"][0]["网页"] == "本科生院网页正文"
    assert [row["正文"] for row in payload["群消息"][1:]] == ["这条是校内通知", "晚间自习的同学可以关注"]
    api.send_private_msg.assert_awaited_once()


@pytest.mark.parametrize("source,has_summary", [
    ("nearby", True), ("get_msg", True), ("other_group", False), ("other_url", False),
])
async def test_link_with_no_page_looks_for_matching_qq_summary(runner, monkeypatch, source, has_summary):
    svc, api = runner
    monkeypatch.setattr(submission, "read_link_preview", AsyncMock(return_value=""))
    stamp = int(time.time())
    url = "https://mp.weixin.qq.com/s/article"
    card = {"type": "share", "data": {"url": url if source != "other_url" else url + "2",
                                     "title": "校园活动", "content": "周五晚开放参加"}}
    api.call = AsyncMock(return_value={"status": "ok", "retcode": 0, "data": event(
        1, stamp, group=20 if source == "other_group" else GROUP_ID, segments=(card,),
    )})
    if source == "nearby":
        svc._rows["2"] = submission._Message.from_event(event(2, stamp + 2, user=12, segments=(card,)))
    svc.observe_event(api, event(1, stamp, url))
    await finish(svc)
    payload = json.loads(svc.gateway.chat.call_args.args[0][1]["content"])
    row = payload["群消息"][0]
    assert row.get("卡片") == ("校园活动 周五晚开放参加" if has_summary else None)
    assert not row.get("网页")
    if source == "nearby":
        api.call.assert_not_awaited()
    else:
        api.call.assert_awaited_once_with("get_msg", {"message_id": 1}, timeout=3.0)


@pytest.mark.parametrize("suggest,score,delivered", [
    (True, 0, False), (True, 1, False), (True, 2, True), (True, 3, True),
    (True, 4, False), (True, "2", False), (True, None, False), (False, 3, False),
])
async def test_push_requires_an_explicit_publishable_score(runner, monkeypatch, suggest, score, delivered):
    svc, api = runner
    monkeypatch.setattr(submission, "read_link_preview", AsyncMock(return_value="新活动通知"))
    result = json.loads(svc.gateway.chat.return_value)
    result.update(suggest=suggest, editorial_score=score)
    svc.gateway.chat.return_value = json.dumps(result)
    svc.observe_event(api, event(1, int(time.time()), "https://ugs.hust.edu.cn/notice.html"))
    await finish(svc)
    svc.gateway.chat.assert_called_once()
    assert api.send_private_msg.await_count == int(delivered)
    if delivered:
        qq, body = api.send_private_msg.await_args.args
        assert qq == 99
        assert body.splitlines() == ["【疑似投稿】校园新消息", "部分教学楼延长晚间开放时间。", "https://ugs.hust.edu.cn/notice.html"]


@pytest.mark.parametrize("editors,expected", [({88, 89}, [88, 89]), (set(), []), (None, [])])
async def test_editor_mode_only_delivers_content_to_the_duty_roster(runner, editors, expected):
    svc, api = runner
    svc.mode = "editors"
    svc.editor_duty.editors_on_duty.return_value = editors
    svc.observe_event(api, event(1, int(time.time()), "投稿，部分教学楼延长晚间开放时间。"))
    await finish(svc)
    svc.editor_duty.editors_on_duty.assert_awaited_once()
    assert [call.args for call in api.send_private_msg.await_args_list] == [
        (qq, "【疑似投稿】校园新消息\n部分教学楼延长晚间开放时间。") for qq in expected
    ]


@pytest.mark.parametrize("offsets,positive", [((), False), ((-61, 60), True), ((-60, 60), False)])
async def test_image_requires_exactly_one_text_in_both_directions(runner, offsets, positive):
    svc, api = runner
    stamp = int(time.time()) - 70
    svc.observe_event(api, event(1, stamp, segments=(IMAGE,)))
    for mid, offset in enumerate(offsets, 2):
        svc.observe_event(api, event(mid, stamp + offset, f"原始素材 {offset}"))
    await finish(svc)
    assert svc.vision.resolve_slots.await_count == int(positive)
    assert svc.gateway.chat.call_count == int(positive)
    assert api.send_private_msg.await_count == int(positive)
    if positive:
        payload = json.loads(svc.gateway.chat.call_args.args[0][1]["content"])
        assert payload["关联图片内容"] == "截图说明教室开放时间延长"
        assert [row["正文"] for row in payload["群消息"]] == ["", "原始素材 60"]


async def test_image_history_gap_and_admin_mode_without_roster_lookup(runner):
    svc, api = runner
    svc.on_connect()
    svc.editor_duty.editors_on_duty.return_value = None
    stamp = int(time.time())
    caption = event(1, stamp - 20, "关于校内考试")
    svc.history.fetch.return_value = HistoryResult(False, (caption,))
    svc.observe_event(api, event(2, stamp, segments=(IMAGE,)))
    await finish(svc)
    svc.gateway.chat.assert_not_called()
    svc.history.fetch.return_value = HistoryResult(True, (caption,))
    svc.observe_event(api, event(3, stamp, segments=(IMAGE,)))
    await finish(svc)
    assert svc.history.fetch.await_args.kwargs["target_id"] == GROUP_ID
    assert api.send_private_msg.await_args.args[0] == 99
    svc.editor_duty.editors_on_duty.assert_not_awaited()


async def test_close_cancels_pending_review(runner):
    svc, api = runner
    svc.delay = 60
    svc.observe_event(api, event(1, int(time.time()), "投稿"))
    await svc.close()
    assert not svc._tasks
    svc.gateway.chat.assert_not_called()
    api.send_private_msg.assert_not_awaited()


@pytest.mark.parametrize("value", ["https://127.0.0.1/", "https://１２７.０.０.１/",
                                  "http://127.000.000.001/", "http://0177.0.0.1/",
                                  "https://[::ffff:192.168.0.1]/", "https://user@example.org/"])
def test_reject_nonpublic_literals_and_credentials(value):
    assert _web_url(value) == ""


async def test_resolver_filters_nonpublic_dns_answers(monkeypatch):
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", AsyncMock(return_value=[
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.168.0.1", 443)),
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443)),
    ]))
    answers = await _PublicResolver().resolve("example.org", port=443)
    assert [answer["host"] for answer in answers] == ["8.8.8.8"]


async def test_resolver_uses_public_fallback_only_for_fake_ip(monkeypatch):
    loop = asyncio.get_running_loop()
    local_lookup = AsyncMock(return_value=[
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("198.18.0.45", 443)),
    ])
    monkeypatch.setattr(loop, "getaddrinfo", local_lookup)
    resolver = _PublicResolver()
    resolver._resolve_proxy_dns = AsyncMock(return_value=[{"host": "8.8.8.8"}])
    assert await resolver.resolve("example.org", port=443) == [{"host": "8.8.8.8"}]
    resolver._resolve_proxy_dns.assert_awaited_once_with("example.org", 443, socket.AF_UNSPEC)
    local_lookup.return_value = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.168.0.1", 443))]
    with pytest.raises(OSError):
        await resolver.resolve("example.org", port=443)
    assert resolver._resolve_proxy_dns.await_count == 1


def test_extract_bare_link_and_share_without_tracking_fragment():
    urls, summary = link_material("通知：https://ugs.hust.edu.cn/notice#top。", [{
        "type": "share", "data": {"url": "https://ugs.hust.edu.cn/notice", "title": "标题", "content": "摘要"},
    }])
    assert urls == ("https://ugs.hust.edu.cn/notice",)
    assert summary == "标题 摘要"
