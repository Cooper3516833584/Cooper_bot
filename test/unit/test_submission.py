import asyncio
import json
import socket
import time
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from cooper_bot.modules.calendar import submission
from cooper_bot.modules.calendar.submission import GROUP_ID, SubmissionService
from cooper_bot.modules.calendar.submission_links import (
    LinkPreview, _PublicResolver, _web_url, _wechat_preview, link_material, wechat_article_key,
)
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
    gateway = SimpleNamespace(search_web=Mock(return_value=[]), chat=Mock(return_value=json.dumps({
        "suggest": True, "editorial_score": 2, "title": "校园新消息", "summary": "部分教学楼延长晚间开放时间。", "source": 1,
    })))
    vision = SimpleNamespace(ready=True, create_slots_from_event=Mock(return_value=["image"]),
                             ocr_image=AsyncMock(return_value=("", "")), ask_image_json=AsyncMock(),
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


@pytest.mark.parametrize("text,review", [
    ("【图书馆安排】本周延长开放时间", True),
    ("［讲座预告］明晚七点在东九举行", True),
    ("[场地调整]活动改在西操场", True),
    ("〔报名提醒〕周五截止", True),
    ("〖校车安排〗周日调整班次", True),
    ("聊天中提到【讲座预告】", False),
    ("［ ］没有标题", False),
    ("【讲座预告］括号不匹配", False),
])
async def test_bracket_heading_triggers_review_without_bypassing_score(runner, text, review):
    svc, api = runner
    svc.delay = 0.02
    svc.gateway.chat.return_value = json.dumps({"suggest": False, "editorial_score": 1})
    svc.observe_event(api, event(1, int(time.time()), text))
    await asyncio.sleep(0)
    svc.gateway.chat.assert_not_called()
    await finish(svc)
    assert svc.gateway.chat.call_count == int(review)
    if review:
        payload = json.loads(svc.gateway.chat.call_args.args[0][1]["content"])
        assert payload["触发"] == "资讯关键词"
        assert payload["群消息"][0]["正文"] == text
    api.send_private_msg.assert_not_awaited()


async def test_news_link_uses_one_delayed_review_and_respects_threshold(runner, monkeypatch):
    svc, api = runner
    svc.delay = 0.02
    preview = AsyncMock(return_value=LinkPreview("body", "演练通知"))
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
    fetch = AsyncMock(return_value=LinkPreview("body", "本科生院网页正文"))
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
    assert [call.args for call in fetch.await_args_list] == [(url,), (url,)]
    assert svc.gateway.chat.call_count == 2
    payload = json.loads(svc.gateway.chat.call_args_list[0].args[0][1]["content"])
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
    monkeypatch.setattr(submission, "read_link_preview", AsyncMock(return_value=LinkPreview("verification")))
    stamp = int(time.time())
    url = "https://mp.weixin.qq.com/s/article?scene=1"
    article = "other" if source == "other_url" else "article"
    card = {"type": "share", "data": {"url": f"https://mp.weixin.qq.com/s/{article}?scene=2",
                                     "title": "校园活动", "content": "周五晚开放参加"}}
    api.call = AsyncMock(return_value={"status": "ok", "retcode": 0, "data": event(
        1, stamp, group=20 if source == "other_group" else GROUP_ID, segments=(card,),
    )})
    if source == "nearby":
        svc._rows["2"] = submission._Message.from_event(event(2, stamp - 2, user=12, segments=(card,)))
    svc.observe_event(api, event(1, stamp, url))
    await finish(svc)
    assert svc.gateway.chat.call_count == int(has_summary)
    if has_summary:
        payload = json.loads(svc.gateway.chat.call_args.args[0][1]["content"])
        row = payload["群消息"][0]
        assert row["卡片"] == "校园活动 周五晚开放参加"
        assert not row.get("网页")
    if source == "nearby":
        api.call.assert_not_awaited()
    else:
        api.call.assert_awaited_once_with("get_msg", {"message_id": 1}, timeout=3.0)


async def test_wechat_bare_link_waits_for_material_then_reviews_only_once(runner, monkeypatch):
    svc, api = runner
    svc.delay = 0.02
    svc.gateway.chat.return_value = json.dumps({"suggest": False, "editorial_score": 1})
    fetch = AsyncMock(return_value=LinkPreview("verification"))
    monkeypatch.setattr(submission, "read_link_preview", fetch)
    stamp = int(time.time()) - 40
    url = "https://mp.weixin.qq.com/s/article"
    svc.observe_event(api, event(1, stamp, f"投个稿 {url}?scene=1"))
    svc.observe_event(api, event(2, stamp + 1, "刚才去吃饭了", user=12))
    await finish(svc)
    svc.gateway.chat.assert_not_called()

    svc.observe_event(api, event(3, stamp + 3, url + "?scene=2"))
    svc.observe_event(api, event(4, stamp + 4, "校图书馆周五开放到晚上十一点", user=12,
                                 segments=({"type": "reply", "data": {"id": "3"}},)))
    await asyncio.sleep(0)
    svc.gateway.chat.assert_not_called()
    await finish(svc)
    svc.gateway.chat.assert_called_once()
    payload = json.loads(svc.gateway.chat.call_args.args[0][1]["content"])
    assert [row["正文"] for row in payload["群消息"]] == [url + "?scene=2", "校图书馆周五开放到晚上十一点"]

    svc.observe_event(api, event(5, stamp + 5, url + "?scene=3"))
    await finish(svc)
    svc.gateway.chat.assert_called_once()
    assert fetch.await_count == 3
    api.send_private_msg.assert_not_awaited()


async def test_wechat_simultaneous_shares_review_once_even_when_rejected(runner, monkeypatch):
    svc, api = runner
    svc.gateway.chat.return_value = json.dumps({"suggest": False, "editorial_score": 1})
    calls = 0
    both_fetching = asyncio.Event()

    async def preview(_):
        nonlocal calls
        calls += 1
        if calls == 2:
            both_fetching.set()
        await asyncio.wait_for(both_fetching.wait(), timeout=1)
        return LinkPreview("metadata", "校图书馆开放时间调整")

    monkeypatch.setattr(submission, "read_link_preview", preview)
    stamp = int(time.time())
    for mid in (1, 2):
        svc.observe_event(api, event(mid, stamp, f"https://mp.weixin.qq.com/s/article?scene={mid}"))
    await finish(svc)
    svc.gateway.chat.assert_called_once()
    api.send_private_msg.assert_not_awaited()


def test_wechat_long_article_key_keeps_issue_position_and_requires_complete_identity():
    url = "https://mp.weixin.qq.com/s?__biz=MzAb%3D%3D&mid=1000&idx=1&sn=" + "a" * 32
    tracked = url.replace("?", "?scene=12&", 1)
    assert wechat_article_key(url) == wechat_article_key(tracked)
    assert wechat_article_key(url) != wechat_article_key(url.replace("idx=1", "idx=2"))
    assert wechat_article_key(url) != wechat_article_key(url.split("&sn=")[0])


@pytest.mark.parametrize("html,expected", [
    ('<meta property="og:title" content="校园活动"><div id="js_content">讲座周五举办</div>',
     LinkPreview("body", "校园活动\n讲座周五举办")),
    ('<meta property="og:title" content="校园活动"><meta property="og:description" content="周五开放报名">',
     LinkPreview("metadata", "校园活动\n周五开放报名")),
    ("<title>微信公众平台</title><div>当前环境异常，完成验证后即可继续访问</div>", LinkPreview("verification")),
    ("<title>微信公众平台</title><div>此内容已被发布者删除</div>", LinkPreview()),
])
def test_wechat_preview_distinguishes_body_metadata_and_inaccessible_pages(html, expected):
    assert _wechat_preview(html.encode(), "utf-8") == expected


@pytest.mark.parametrize("suggest,score,delivered", [
    (True, 0, False), (True, 1, False), (True, 2, True), (True, 3, True),
    (True, 4, False), (True, "2", False), (True, None, False), (False, 3, False),
])
async def test_push_requires_an_explicit_publishable_score(runner, monkeypatch, suggest, score, delivered):
    svc, api = runner
    monkeypatch.setattr(submission, "read_link_preview", AsyncMock(return_value=LinkPreview("body", "新活动通知")))
    result = json.loads(svc.gateway.chat.return_value)
    result.update(suggest=suggest, editorial_score=score)
    svc.gateway.chat.return_value = json.dumps(result)
    svc.observe_event(api, event(1, int(time.time()), "https://ugs.hust.edu.cn/notice.html"))
    await finish(svc)
    svc.gateway.chat.assert_called_once()
    assert api.send_private_msg.await_count == int(delivered)
    assert svc.gateway.search_web.call_count == int(delivered)
    if delivered:
        qq, body = api.send_private_msg.await_args.args
        assert qq == 99
        assert body.splitlines() == ["【疑似投稿】校园新消息", "部分教学楼延长晚间开放时间。", "https://ugs.hust.edu.cn/notice.html"]


async def test_long_summary_reaches_private_message_in_full(runner):
    svc, api = runner
    summary = "教学楼晚间继续开放，学生可凭校园卡进入。" * 9 + "开放至晚上十一点。"
    assert len(summary) > 160
    result = json.loads(svc.gateway.chat.return_value)
    result["summary"] = summary
    svc.gateway.chat.return_value = json.dumps(result)
    svc.observe_event(api, event(1, int(time.time()), "投稿，教学楼延长晚间开放时间。"))
    await finish(svc)
    api.send_private_msg.assert_awaited_once_with(99, f"【疑似投稿】校园新消息\n{summary}")


@pytest.mark.parametrize("outcome", ["matched", "unrelated", "unsupported", "timeout"])
async def test_web_search_only_adds_supported_facts_to_the_reminder(runner, outcome):
    svc, api = runner
    news_url = "https://www.hust.edu.cn/news/opening-hours.htm"
    evidence = "开放时间统一延长至晚上十一点"
    initial_result = json.dumps({**json.loads(svc.gateway.chat.return_value), "summary": "华科部分教学楼延长晚间开放时间。"})
    svc.gateway.chat.return_value = initial_result
    supplement = {
        "source": 1,
        "event_anchor": "华科",
        "evidence": evidence if outcome != "unsupported" else "全校教学楼均通宵开放",
        "addition": "校方公布，相关教学楼开放至晚上十一点。",
    }
    if outcome == "timeout":
        svc.gateway.search_web.side_effect = TimeoutError
    else:
        svc.gateway.search_web.return_value = [{"title": "华中科技大学教学楼开放公告", "url": news_url, "snippet": evidence}]
        svc.gateway.chat.side_effect = [initial_result, json.dumps({} if outcome == "unrelated" else supplement)]
    svc.observe_event(api, event(1, int(time.time()), "投稿，部分教学楼延长晚间开放时间。"))
    await finish(svc)

    svc.gateway.search_web.assert_called_once_with("校园新消息", timeout=6.0)
    expected = ["【疑似投稿】校园新消息", "华科部分教学楼延长晚间开放时间。"]
    if outcome == "matched":
        expected += [supplement["addition"], news_url]
        search_input = json.loads(svc.gateway.chat.call_args.args[0][-1]["content"])
        assert search_input["sources"][0]["snippet"] == evidence
    assert svc.gateway.chat.call_count == (1 if outcome == "timeout" else 2)
    api.send_private_msg.assert_awaited_once_with(99, "\n".join(expected))


@pytest.mark.parametrize("draft,anchor", [
    ("群内提示称，气温下降导致热水供水不足，请合理安排时间。", "热水供水不足"),
    ("华科群内提示称，近期后勤服务中心热水供水不足。", "后勤服务中心"),
])
async def test_search_addendum_rejects_other_university_even_if_model_selects_it(runner, draft, anchor):
    svc, api = runner
    evidence = "后勤服务中心提醒，气温下降导致热水供水不足。"
    initial = {**json.loads(svc.gateway.chat.return_value), "title": "热水供应提醒", "summary": draft}
    svc.gateway.search_web.return_value = [{"title": "台湾海洋大学第四宿舍公告", "snippet": evidence,
                                            "url": "https://stu.ntou.edu.tw/p/16-1023-119549.php"}]
    svc.gateway.chat.side_effect = [json.dumps(initial), json.dumps({
        "source": 1, "event_anchor": anchor, "evidence": evidence, "addition": "台湾海洋大学第四宿舍有电热水器。",
    })]
    svc.observe_event(api, event(1, int(time.time()), "投稿，热水供应有变化。"))
    await finish(svc)
    api.send_private_msg.assert_awaited_once_with(99, f"【疑似投稿】热水供应提醒\n{draft}")


@pytest.mark.parametrize("evidence,expected", [
    ("孙志洋到华中科技大学调研，校党委书记和校长参加活动。", False),
    ("平台确认已将该篇华中科技大学调研笔记设为不可见，处置期限为七天。", True),
])
async def test_search_addendum_requires_evidence_about_the_post_moderation(runner, evidence, expected):
    svc, _ = runner
    url = "https://example.org/hust-report"
    svc.gateway.search_web.return_value = [{"title": "华中科技大学调研报道", "snippet": evidence, "url": url}]
    svc.gateway.chat.return_value = json.dumps({
        "source": 1, "event_anchor": "华中科技大学", "evidence": evidence, "addition": f"据报道，{evidence}",
    })
    addendum = await svc._search_addendum("华中科技大学调研相关笔记被平台处置", "群聊截图显示笔记被设为不可见。")
    assert addendum == ((f"据报道，{evidence}", url) if expected else None)


async def test_search_addendum_accepts_evidence_from_the_same_wechat_article(runner):
    svc, _ = runner
    url = "https://mp.weixin.qq.com/s/notice"
    evidence = "热水供应时间调整至晚上十一点。"
    svc.gateway.search_web.return_value = [{"title": "热水通知", "snippet": evidence, "url": url + "?scene=2"}]
    svc.gateway.chat.return_value = json.dumps({"source": 1, "evidence": evidence, "addition": evidence})
    assert await svc._search_addendum("热水通知", "群内转发了一则热水通知。", (url + "?scene=1",)) == (
        evidence, url + "?scene=2",
    )


@pytest.mark.parametrize("duplicate", [True, False])
async def test_today_comparison_precedes_search_and_permits_updates_at_the_same_url(runner, monkeypatch, duplicate):
    svc, api = runner
    url = "https://mp.weixin.qq.com/s/updates"
    monkeypatch.setattr(submission, "read_link_preview", AsyncMock(return_value=LinkPreview("body", "官方通报已发布")))
    svc.history.store = SimpleNamespace(sent_private_texts=AsyncMock(return_value=(
        f"【疑似投稿】校园新消息\n部分教学楼延长晚间开放时间。\n{url}?scene=1",
    )))
    summary = "原定开放方案有调整。" if duplicate else "校方确认开放时间延至晚上十一点。"
    review = {**json.loads(svc.gateway.chat.return_value), "summary": summary}
    calls = []

    def chat(messages, **kwargs):
        if messages[0]["content"] == submission._DUPLICATE_PROMPT:
            calls.append("duplicate")
            payload = json.loads(messages[1]["content"])
            assert payload["previous"][0]["same_link"] is True
            return json.dumps({"duplicate": duplicate, "source": 1})
        return json.dumps(review)

    svc.gateway.chat.side_effect = chat
    svc.gateway.search_web.side_effect = lambda *args, **kwargs: calls.append("search") or []
    svc.observe_event(api, event(1, int(time.time()), url + "?scene=2"))
    await finish(svc)
    assert calls == (["duplicate"] if duplicate else ["duplicate", "search"])
    assert api.send_private_msg.await_count == int(not duplicate)


async def test_changed_wechat_evidence_can_pass_in_process_duplicate_review(runner, monkeypatch):
    svc, api = runner
    url = "https://mp.weixin.qq.com/s/updates"
    monkeypatch.setattr(submission, "read_link_preview", AsyncMock(side_effect=[
        LinkPreview("body", "部分教学楼延长晚间开放时间。"), LinkPreview("body", "校方确认开放至晚上十一点。"),
    ]))
    initial = json.loads(svc.gateway.chat.return_value)
    svc.gateway.chat.side_effect = [json.dumps(initial), json.dumps({**initial, "summary": "校方确认开放至晚上十一点。"}),
                                   json.dumps({"duplicate": False})]
    for mid in (1, 2):
        svc.observe_event(api, event(mid, int(time.time()), url))
        await finish(svc)
    assert api.send_private_msg.await_count == 2


async def test_same_day_concurrent_matches_search_and_send_only_once(runner):
    svc, api = runner
    svc.history.store = SimpleNamespace(sent_private_texts=AsyncMock(return_value=()))
    for mid in (1, 2):
        svc.observe_event(api, event(mid, int(time.time()), "投稿，部分教学楼延长晚间开放时间。"))
    await finish(svc)
    svc.gateway.search_web.assert_called_once()
    api.send_private_msg.assert_awaited_once()


async def test_failed_private_send_does_not_count_as_a_delivered_duplicate(runner):
    svc, api = runner
    api.send_private_msg.side_effect = [{"status": "failed", "retcode": 100}, {"status": "ok", "retcode": 0}]
    for mid in (1, 2):
        svc.observe_event(api, event(mid, int(time.time()), "投稿，部分教学楼延长晚间开放时间。"))
        await finish(svc)
    assert svc.gateway.search_web.call_count == 2
    assert api.send_private_msg.await_count == 2


async def test_daily_duplicate_history_resets_at_local_midnight(runner, monkeypatch):
    svc, api = runner
    local_now = datetime(2026, 12, 14, 23, 59, tzinfo=submission._TZ)
    monkeypatch.setattr(submission, "datetime", SimpleNamespace(now=lambda _: local_now))
    svc.history.store = SimpleNamespace(sent_private_texts=AsyncMock(return_value=()))
    keys = {("title", "图书馆通知")}
    assert await svc._send(api, 9, "图书馆通知", "图书馆延长开放。", (), keys)
    assert await svc._send(api, 9, "图书馆通知", "图书馆延长开放。", (), keys)
    local_now = local_now.replace(day=15, hour=0, minute=1)
    assert await svc._send(api, 9, "图书馆通知", "图书馆延长开放。", (), keys)
    assert api.send_private_msg.await_count == 2
    midnight = int(local_now.replace(minute=0).timestamp())
    svc.history.store.sent_private_texts.assert_awaited_with(9, "【疑似投稿】", midnight, int(local_now.timestamp()))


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
    assert all(call.kwargs == {"group_id": GROUP_ID} for call in api.send_private_msg.await_args_list)


@pytest.mark.parametrize("mode,retcodes,mirrored", [
    ("editors", [0, 0], True), ("editors", [1, 0], True), ("editors", [1, 1], False), ("admin", [0], False),
])
async def test_submission_mirror_follows_confirmed_editor_private_send(runner, mode, retcodes, mirrored):
    svc, api = runner
    svc.mode = mode
    svc.editor_duty.editors_on_duty.return_value = {88, 89}
    svc.submission_labels = SimpleNamespace(publish=AsyncMock())
    api.send_private_msg.side_effect = [
        {"status": "ok" if code == 0 else "failed", "retcode": code} for code in retcodes
    ]
    svc.observe_event(api, event(1, int(time.time()), "投稿，部分教学楼延长晚间开放时间。"))
    await finish(svc)
    assert api.send_private_msg.await_count == len(retcodes)
    assert svc.submission_labels.publish.await_count == int(mirrored)
    if mirrored:
        svc.submission_labels.publish.assert_awaited_once_with(
            api, 9, GROUP_ID, "【疑似投稿】校园新消息\n部分教学楼延长晚间开放时间。",
        )


@pytest.mark.parametrize("offset", [-60, 60, None])
async def test_image_with_one_ordinary_text_does_not_trigger_submission(runner, offset):
    svc, api = runner
    stamp = int(time.time()) - 70
    if offset is None:
        svc.observe_event(api, event(1, stamp, "普通消息", segments=(IMAGE,)))
    else:
        svc.observe_event(api, event(1, stamp, segments=(IMAGE,)))
        svc.observe_event(api, event(2, stamp + offset, "普通消息"))
    await finish(svc)
    svc.vision.resolve_slots.assert_not_awaited()
    svc.vision.ask_image_json.assert_not_awaited()
    svc.gateway.chat.assert_not_called()
    api.send_private_msg.assert_not_awaited()
    if offset is None:
        svc.vision.ocr_image.assert_not_awaited()


@pytest.mark.parametrize("scanned,score", [
    ("磁盘空间统计", None), ("磁盘清理完成", 1), ("教室开放通\n知", 1), ("教室开放通\n知", 2),
])
async def test_standalone_image_ocr_gates_multimodal_review(runner, scanned, score):
    svc, api = runner
    svc.delay = 0.02
    stamp = int(time.time()) - 40
    image_url = "data:image/jpeg;base64,cGljdHVyZQ=="
    svc.vision.ocr_image.return_value = scanned, image_url
    result = json.loads(svc.gateway.chat.return_value)
    svc.vision.ask_image_json.return_value = {**result, "source": 2, "editorial_score": score}
    for row in (event(1, stamp - 240, "窗口外"), event(2, stamp - 120, "有人问晚上几点关门"),
                event(3, stamp, segments=(IMAGE,)), event(4, stamp, "其他群", group=20),
                event(5, stamp + 3, "谢谢")):
        svc.observe_event(api, row)
    await asyncio.sleep(0)
    svc.vision.ocr_image.assert_not_awaited()
    await finish(svc)
    svc.vision.ocr_image.assert_awaited_once_with(api, "image")
    svc.vision.resolve_slots.assert_not_awaited()
    svc.gateway.chat.assert_not_called()
    assert svc.vision.ask_image_json.await_count == int(score is not None)
    assert api.send_private_msg.await_count == int(score == 2)
    if score is not None:
        actual_url, prompt = svc.vision.ask_image_json.await_args.args
        assert actual_url == image_url
        assert "已有证据给整数分" in prompt
        payload = json.loads(prompt.splitlines()[-1])
        assert payload["图片OCR"] == scanned
        assert payload["触发序号"] == 2 and payload["群消息"][1]["图片"] is True
        assert [row["正文"] for row in payload["群消息"]] == ["有人问晚上几点关门", "", "谢谢"]
    if score == 2:
        assert api.send_private_msg.await_args.args[1].startswith("【疑似投稿】")


async def test_multiple_images_without_captions_do_not_enter_single_image_ocr(runner):
    svc, api = runner
    svc.observe_event(api, event(1, int(time.time()), segments=(IMAGE, IMAGE)))
    await finish(svc)
    svc.vision.ocr_image.assert_not_awaited()
    svc.vision.ask_image_json.assert_not_awaited()
    api.send_private_msg.assert_not_awaited()


async def test_keyword_review_keeps_related_image_from_partial_history(runner):
    svc, api = runner
    svc.on_connect()
    svc.editor_duty.editors_on_duty.return_value = None
    stamp = int(time.time())
    picture = event(1, stamp - 20, segments=(IMAGE,))
    svc.history.fetch.return_value = HistoryResult(False, (picture,))
    svc.observe_event(api, event(2, stamp, "投稿"))
    await finish(svc)
    payload = json.loads(svc.gateway.chat.call_args.args[0][1]["content"])
    assert payload["触发"] == "投稿字眼"
    assert payload["关联图片内容"] == "截图说明教室开放时间延长"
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
