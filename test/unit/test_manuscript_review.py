from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from cooper_bot.modules.calendar.manuscript_review import ManuscriptReviewService
from cooper_bot.modules.vision import vision_skill


def segment(kind, **data):
    return {"type": kind, "data": data}


def event(mid, *parts, author=5, group=90, **extra):
    return {
        "post_type": "message", "message_type": "group", "message_id": mid,
        "self_id": 2, "group_id": group, "user_id": author, "message": list(parts), **extra,
    }


def review_response(*issues):
    return {"drafts": [{"issues": list(issues), "suggestions": []}]}


class Gateway:
    def __init__(self, result, *, classify="draft"):
        self.result = result
        self.classify = classify
        self.inputs = []

    def chat(self, messages, **_):
        purpose = messages[0]["content"]
        self.inputs.append(json.loads(messages[1]["content"]))
        result = {"decision": self.classify} if purpose.startswith("你判断") else self.result
        return json.dumps(result, ensure_ascii=False)


def setup(gateway, group_id=90, notify_users=()):
    log = SimpleNamespace(info=lambda _: None, warning=lambda _: None)
    vision = SimpleNamespace(
        ready=True, inspect_image_json=AsyncMock(return_value={"observation": "左上方有无关状态栏"}),
    )
    api = SimpleNamespace(
        call=AsyncMock(return_value={"status": "ok", "retcode": 0}),
        send_group_msg=AsyncMock(return_value={"status": "ok", "retcode": 0}),
    )
    service = ManuscriptReviewService(
        log, group_id=group_id, gateway=gateway, vision=vision, rules="审稿规则", delay=0.02,
        notify_users=notify_users,
    )
    return service, api, vision


async def finish(service):
    await asyncio.wait_for(asyncio.gather(*tuple(service._jobs.values())), timeout=2)


@pytest.mark.parametrize("tag", ["##", "＃＃", "#＃", "＃快讯#", "#快讯＃", "＃快讯＃"])
async def test_direct_fixed_window_preserves_text_and_groups_only_same_author(tag):
    gateway = Gateway(review_response())
    service, api, vision = setup(gateway)
    header = f"{tag} 【标题】\n\n第一段。"
    service.observe_event(api, event(10, segment("at", qq="3"), segment("text", text=header)))
    service.observe_event(api, event(11, segment("text", text="正文续行。\n\n（编辑甲）")))
    service.observe_event(api, event(12, segment("image", file="first")))
    service.observe_event(api, event(12, segment("image", file="first")))
    service.observe_event(api, event(13, segment("image", file="not-editor"), author=9))
    service.observe_event(api, event(14, segment("text", text="#快讯# 别群。"), group=99))
    service.observe_event(api, event(15, segment("reply", id="777"), segment("text", text="无关回复")))
    assert not gateway.inputs
    await finish(service)
    assert [part["text"] for part in gateway.inputs[0]["parts"]] == [
        header, "正文续行。\n\n（编辑甲）", "",
    ]
    assert gateway.inputs[1]["images"] == {"3.1": "左上方有无关状态栏"}
    vision.inspect_image_json.assert_awaited_once()
    api.send_group_msg.assert_awaited_once()
    group, message = api.send_group_msg.await_args.args
    assert group == 90
    assert message == [
        segment("reply", id="10"), segment("text", text="未发现明确格式问题。"),
    ]


async def test_image_before_trigger_and_consecutive_drafts_stay_separate():
    gateway = Gateway(review_response())
    service, api, _ = setup(gateway)
    service.observe_event(api, event(9, segment("image", file="prior")))
    service.observe_event(api, event(10, segment("text", text="#快讯# 第一篇。")))
    service.observe_event(api, event(11, segment("text", text="#迷惑# 另一篇。")))
    service.observe_event(api, event(12, segment("image", file="second")))
    await finish(service)
    initial_payloads = [value for value in gateway.inputs if "images" not in value]
    assert sorted([tuple(part["text"] for part in item["parts"]) for item in initial_payloads]) == [
        ("", "#快讯# 第一篇。"), ("#迷惑# 另一篇。", ""),
    ]
    assert api.send_group_msg.await_count == 2


async def test_forward_gets_every_node_and_resolves_nested_images():
    issues = [
        {"location": "2", "quote": "＃快讯＃", "kind": "text", "problem": "井号是全角", "fix": "使用半角井号"},
        {"location": "3.1", "quote": "", "kind": "image", "problem": "左上方有无关状态栏", "fix": "裁掉状态栏"},
    ]
    gateway = Gateway(review_response(*issues))
    gateway.result["drafts"][0]["suggestions"] = [{"location": "3.2", "text": "可提高亮度"}]
    service, api, vision = setup(gateway)
    vision.inspect_image_json.side_effect = [
        OSError("early image unavailable"),
        {"observation": "左上方有无关状态栏"},
        {"observation": "画面偏暗"},
    ]
    api.call.side_effect = [
        {"status": "ok", "retcode": 0, "data": {"messages": [
            {"content": [segment("image", file="early")]},
            {"message": [segment("text", text="＃快讯＃ 一行正文。")]},
            {"content": [segment("forward", id="nested")]},
            {"content": [segment("text", text="（喻家山下编辑甲）")]},
        ]}},
        {"status": "ok", "retcode": 0, "data": {"messages": [
            {"content": [segment("image", file="late"), segment("image", file="last")]},
        ]}},
        {"status": "ok", "retcode": 0},
        {"status": "ok", "retcode": 0},
    ]
    service.observe_event(api, event(20, segment("forward", id="outer")))
    await finish(service)
    assert [(call.args[0], call.args[1]) for call in api.call.await_args_list] == [
        ("get_forward_msg", {"message_id": "outer"}),
        ("get_forward_msg", {"message_id": "nested"}),
        ("set_msg_emoji_like", {"message_id": 20, "emoji_id": "289", "set": True}),
        ("set_msg_emoji_like", {"message_id": 20, "emoji_id": "289", "set": False}),
    ]
    assert list(gateway.inputs[1]["images"]) == ["3.1", "3.2"]
    assert gateway.inputs[1]["parts"][-1]["lines"] == ["（喻家山下编辑甲）"]
    assert vision.inspect_image_json.await_count == 3
    output = api.send_group_msg.await_args.args[1][-1]["data"]["text"]
    assert "标签「＃快讯＃」" in output
    assert "第 2 张图：左上方有无关状态栏" in output
    assert "建议（第 3 张图）：可提高亮度" in output
    assert "1 张图片未能完成视觉检查" in output


async def test_ordinary_candidate_is_classified_and_silent_without_image_call():
    gateway = Gateway(review_response(), classify="ordinary")
    service, api, vision = setup(gateway)
    service.observe_event(api, event(20, segment("text", text="我们聊聊 #快讯# 这个 tag 的用法？")))
    service.observe_event(api, event(21, segment("image", file="ignored")))
    await finish(service)
    assert len(gateway.inputs) == 1
    api.call.assert_not_awaited()
    api.send_group_msg.assert_not_awaited()
    vision.inspect_image_json.assert_not_awaited()


async def test_partial_forward_and_image_error_keep_grounded_text_result():
    gateway = Gateway(review_response(
        {"location": "1", "quote": "假造的证据", "kind": "text", "problem": "错误", "fix": "改掉"},
        {"location": "1", "quote": "", "kind": "image_missing", "problem": "少图", "fix": "补图"},
        {"location": "1", "quote": "＃快讯＃", "kind": "text", "problem": "全角井号", "fix": "改为半角"},
    ))
    service, api, vision = setup(gateway)
    warnings = []
    service.log.warning = warnings.append
    api.call.return_value = {"status": "failed", "retcode": 1200}
    vision.inspect_image_json.side_effect = OSError("https://a/1.png?token=secret")
    service.observe_event(api, event(1, segment("forward", id="unreadable", content=[
        {"message": [segment("text", text="＃快讯＃ 正文。"), segment("image", file="bad")]},
        {"message": [segment("forward", id="missing")]},
    ])))
    await finish(service)
    reply = api.send_group_msg.await_args.args[1][-1]["data"]["text"]
    assert "全角井号" in reply
    assert "假造的证据" not in reply and "补图" not in reply
    assert "接收内容不完整" in reply and "1 张图片未能" in reply
    assert any("消息 1，配图 1.1" in entry and "OSError" in entry for entry in warnings)
    assert all("token=secret" not in entry for entry in warnings)


@pytest.mark.parametrize("semaphore_name", ["_image_preparation_slots", "_semaphore"])
async def test_image_queue_wait_does_not_use_stage_timeout(monkeypatch, semaphore_name):
    service, api, _ = setup(Gateway(review_response()))
    vision = vision_skill.VisionSkill(service.log)
    service.vision = vision
    vision._prepare_image = AsyncMock(return_value=("image", b"image"))
    vision._request_image = AsyncMock(return_value='{"observation":"配图清晰"}')
    semaphore = asyncio.Semaphore(1)
    monkeypatch.setattr(vision, semaphore_name, semaphore)
    monkeypatch.setattr(vision_skill, "_INSPECTION_STAGE_TIMEOUT", 0.01)

    async with semaphore:
        check = asyncio.create_task(service._inspect(api, "3.1", {}, mid=1))
        await asyncio.sleep(0.03)
        assert not check.done()
        vision._request_image.assert_not_awaited()

    assert await asyncio.wait_for(check, timeout=1) == ("3.1", "配图清晰")
    assert not semaphore.locked()


@pytest.mark.parametrize(("blocked", "reason"), [
    ("_image_preparation_slots", "取图排队超时"),
    ("_semaphore", "模型请求排队超时"),
    ("_prepare_image", "取图超时"),
    ("_request_image", "模型请求超时"),
])
async def test_image_timeout_logs_which_stage_failed(monkeypatch, blocked, reason):
    service, api, _ = setup(Gateway(review_response()))
    warnings = []
    service.log.warning = warnings.append
    vision = vision_skill.VisionSkill(service.log)
    service.vision = vision
    vision._prepare_image = AsyncMock(return_value=("image", b"image"))
    vision._request_image = AsyncMock(return_value='{"observation":"配图清晰"}')
    vision._image_preparation_slots = asyncio.Semaphore(1)
    vision._semaphore = asyncio.Semaphore(1)

    if blocked in {"_image_preparation_slots", "_semaphore"}:
        monkeypatch.setattr(vision_skill, "_INSPECTION_QUEUE_TIMEOUT", 0)
        async with getattr(vision, blocked):
            assert await service._inspect(api, "3.1", {}, mid=1) == ("3.1", "")
    else:
        async def stall(*args, **kwargs):
            await asyncio.Event().wait()

        monkeypatch.setattr(vision_skill, "_INSPECTION_STAGE_TIMEOUT", 0)
        getattr(vision, blocked).side_effect = stall
        assert await service._inspect(api, "3.1", {}, mid=1) == ("3.1", "")

    assert warnings == [f"识图失败（媒体审稿，消息 1，配图 3.1）：{reason}（TimeoutError）"]
    assert not vision._image_preparation_slots.locked() and not vision._semaphore.locked()


async def test_image_timeout_logs_wrapped_download_and_sdk_errors():
    from httpx import Request
    from openai import APITimeoutError

    service, api, _ = setup(Gateway(review_response()))
    warnings = []
    service.log.warning = warnings.append
    vision = vision_skill.VisionSkill(service.log, downloader=AsyncMock(side_effect=TimeoutError()))
    service.vision = vision
    assert await service._inspect(api, "3.1", {"url": "https://example.invalid/image"}, mid=1) == ("3.1", "")

    vision._prepare_image = AsyncMock(return_value=("image", b"image"))
    vision._request_image = AsyncMock(side_effect=APITimeoutError(request=Request("POST", "https://example.invalid")))
    assert await service._inspect(api, "3.2", {}, mid=1) == ("3.2", "")
    assert warnings == [
        "识图失败（媒体审稿，消息 1，配图 3.1）：取图超时（TimeoutError）",
        "识图失败（媒体审稿，消息 1，配图 3.2）：模型请求超时（APITimeoutError）",
    ]


async def test_self_replay_and_recalled_anchor_do_not_send():
    gateway = Gateway(review_response())
    service, api, _ = setup(gateway)
    text = segment("text", text="#快讯# 正文。")
    service.observe_event(api, event(1, text, author=2))
    service.observe_event(api, event(2, text, _qq_replayed="query"))
    service.observe_event(api, event(3, text))
    service.observe_event(api, event(3, post_type="notice", notice_type="group_recall"))
    await asyncio.sleep(0)
    await service.close()
    assert not gateway.inputs
    api.send_group_msg.assert_not_awaited()


@pytest.mark.parametrize("via_forward, result_confirmed, issue_quote", [
    (False, True, None), (True, True, None), (False, False, None),
    (False, True, "测试正文"), (True, True, "缺失的证据"),
])
async def test_draft_reaction_and_editor_notification_order(via_forward, result_confirmed, issue_quote):
    response = review_response() if issue_quote is None else review_response({
        "location": "1", "quote": issue_quote, "kind": "text", "problem": "用词格式不符", "fix": "改成规范写法",
    })
    service, api, _ = setup(Gateway(response), notify_users=(101, 102, 103))
    order = []

    async def react(action, params, **_):
        assert action == "set_msg_emoji_like"
        order.append(("reaction", params))
        return {"status": "ok", "retcode": 0}

    async def send(group_id, message):
        assert group_id == 90
        if message[0]["type"] == "reply":
            order.append(("result", message))
            return {"status": "ok", "retcode": 0} if result_confirmed else None
        order.append(("notification", message))
        return {"status": "ok", "retcode": 0}

    api.call.side_effect = react
    api.send_group_msg.side_effect = send
    content = segment("text", text="#快讯# 测试正文。")
    submission = segment("forward", content=[{"message": [content]}]) if via_forward else content
    service.observe_event(api, event(71, submission))
    await finish(service)

    assert order[0] == ("reaction", {"message_id": 71, "emoji_id": "289", "set": True})
    assert order[1][0] == "result" and order[1][1][0] == segment("reply", id="71")
    assert order[2] == ("reaction", {"message_id": 71, "emoji_id": "289", "set": False})
    if result_confirmed and issue_quote is None:
        assert order[3][0] == "notification"
        assert [part["data"]["qq"] for part in order[3][1] if part["type"] == "at"] == ["101", "102", "103"]
        assert "".join(part["data"]["text"] for part in order[3][1] if part["type"] == "text").strip() == ""
        assert api.send_group_msg.await_count == 2
    else:
        assert len(order) == 3 and api.send_group_msg.await_count == 1


async def test_interrupted_review_clears_processing_reaction():
    service, api, _ = setup(Gateway(review_response()), notify_users=(101, 102, 103))
    in_review = asyncio.Event()

    async def blocked_format(*_, mid):
        in_review.set()
        await asyncio.Event().wait()

    service._review_format = blocked_format
    service.observe_event(api, event(75, segment("text", text="#快讯# 测试正文。")))
    await asyncio.wait_for(in_review.wait(), timeout=2)
    await service.close()

    assert [call.args[1]["set"] for call in api.call.await_args_list] == [True, False]
    api.send_group_msg.assert_not_awaited()


async def test_review_uses_physical_lines_and_rejects_unsupported_layout_and_source():
    gateway = Gateway(review_response(
        {"location": "1", "quote": "【标题】", "kind": "title_linebreak", "problem": "标题后缺少换行", "fix": "换行"},
        {"location": "1", "quote": "【标题】", "kind": "text", "problem": "标题与正文需要空行", "fix": "补空行"},
        {"location": "1", "quote": "", "kind": "source_missing", "problem": "缺少来源", "fix": "补来源",
         "source_ref": "1", "source_quote": "活动开始"},
        {"location": "1", "quote": "12.14", "kind": "text", "problem": "日期写法错误", "fix": "写成12月14日"},
    ))
    service, api, _ = setup(gateway)
    body = "#快讯# 【标题】\n\n12.14，活动开始。\n（喻家山下编辑甲）"
    service.observe_event(api, event(25, segment("text", text=body)))
    await finish(service)
    reviewed = gateway.inputs[1]["parts"][0]
    assert reviewed["title_gap"] == "blank_line"
    assert reviewed["lines"] == body.split("\n")
    reply = api.send_group_msg.await_args.args[1][-1]["data"]["text"]
    assert "12月14日" in reply
    assert "换行" not in reply and "空行" not in reply and "来源" not in reply


@pytest.mark.parametrize("header", ["#山下评# 【标题】", "#山下评#\r\n【标题】"])
async def test_review_locates_a_quote_in_the_ninth_body_paragraph_of_one_message(header):
    quote = "也可以可以用这段时间"
    gateway = Gateway(review_response(
        {"location": "1", "quote": quote, "kind": "text", "problem": "用词重复", "fix": "删去重复的词"},
        {"location": "1", "quote": "重复用语", "kind": "text", "problem": "需核对用语", "fix": "检查原文"},
    ))
    service, api, _ = setup(gateway)
    paragraphs = ["重复用语放在首段。", "第二段有换行，\r\n仍是同一段。"]
    paragraphs.extend(f"说明内容 {number}。" for number in range(3, 9))
    paragraphs.extend([f"这里{quote}思考。", "末段也有重复用语。"])
    body = "\r\n　\r\n".join([header, *paragraphs])
    service.observe_event(api, event(26, segment("text", text=body)))
    await finish(service)

    reply = api.send_group_msg.await_args.args[1][-1]["data"]["text"]
    assert f"正文第 9 段「{quote}」" in reply
    assert "原文「重复用语」" in reply
    assert "第 1 段" not in reply


async def test_multi_message_review_locates_quotes_by_original_line_when_no_blank_lines():
    gateway = Gateway(review_response(
        {"location": "2", "quote": "日期写法", "kind": "text", "problem": "日期格式错误", "fix": "更换格式"},
        {"location": "2", "quote": "喻家山下编辑甲", "kind": "text", "problem": "署名待核对", "fix": "检查署名"},
    ))
    service, api, _ = setup(gateway)
    service.observe_event(api, event(1, segment("text", text="#快讯# 【标题】\n首条正文。")))
    service.observe_event(api, event(2, segment("text", text="续写正文。\n日期写法需修正。\n（喻家山下编辑甲）")))
    await finish(service)

    reply = api.send_group_msg.await_args.args[1][-1]["data"]["text"]
    assert "所在消息原文第 2 行「日期写法」" in reply
    assert "署名「喻家山下编辑甲」" in reply


async def test_direct_uses_only_same_editors_minute_before_trigger_and_followups():
    gateway = Gateway(review_response())
    service, api, vision = setup(gateway)
    service.observe_event(api, event(31, segment("text", text="超过一分钟"), time=939))
    service.observe_event(api, event(32, segment("text", text="刚好六十秒前的正文。"), time=940))
    service.observe_event(api, event(33, segment("image", file="earlier"), time=941))
    service.observe_event(api, event(34, segment("text", text="其他编辑的消息"), author=6, time=989))
    service.observe_event(api, event(35, segment("text", text="三十秒内的补充。"), time=995))
    service.observe_event(api, event(36, segment("text", text="＃＃"), time=1000))
    service.observe_event(api, event(37, segment("text", text="触发后的署名。"), time=1001))
    assert not gateway.inputs
    await finish(service)
    assert [(part["source"], part["text"]) for part in gateway.inputs[0]["parts"]] == [
        ("prior", "刚好六十秒前的正文。"), ("prior", ""), ("prior", "三十秒内的补充。"),
        ("direct", "＃＃"), ("direct", "触发后的署名。"),
    ]
    assert gateway.inputs[1]["images"] == {"2.1": "左上方有无关状态栏"}
    vision.inspect_image_json.assert_awaited_once()
    api.send_group_msg.assert_awaited_once()


async def test_direct_fills_missing_preconnection_context_after_waiting():
    gateway = Gateway(review_response())
    service, api, _ = setup(gateway)
    service.history = SimpleNamespace(fetch=AsyncMock(return_value=SimpleNamespace(
        complete=True, floor=None, messages=(
            event(41, segment("text", text="上线前的正文。"), time=952),
            event(42, segment("image", file="earlier"), time=972),
            event(43, segment("text", text="其他编辑的正文"), author=6, time=973),
        ),
    )))
    service.on_connect(980)
    service.observe_event(api, event(44, segment("text", text="上线后的补充。"), time=995))
    service.observe_event(api, event(45, segment("text", text="##"), time=1000))
    service.history.fetch.assert_not_awaited()
    await finish(service)
    service.history.fetch.assert_awaited_once_with(
        api, scene="group", target_id=90, bot_id=2, lower=940, upper=980, limit=150, max_pages=4,
    )
    assert [part["text"] for part in gateway.inputs[0]["parts"]] == ["上线前的正文。", "", "上线后的补充。", "##"]
    assert gateway.inputs[1]["images"] == {"2.1": "左上方有无关状态栏"}
    api.send_group_msg.assert_awaited_once()


async def test_client_keeps_manuscript_context_and_replies_in_their_enabled_groups(monkeypatch):
    import client

    first_gateway = Gateway(review_response())
    second_gateway = Gateway(review_response())
    first, api, _ = setup(first_gateway)
    second, _, _ = setup(second_gateway, group_id=91)
    reviews = {90: first, 91: second}
    aisvc = SimpleNamespace(
        load_kimi_capability_cache=AsyncMock(return_value=SimpleNamespace(public_forbidden_tools_blocked=True)),
        bootstrap_sync=AsyncMock(),
        bootstrap_post_startup_sync=AsyncMock(),
    )
    incoming = [
        event(41, segment("text", text="甲群的上文。"), group=90),
        event(41, segment("text", text="乙群的上文。"), group=91),
        event(42, segment("text", text="#快讯# 甲群的稿件。"), group=90),
        event(42, segment("text", text="#快讯# 乙群的稿件。"), group=91),
        event(42, segment("text", text="#快讯# 未开放群的稿件。"), group=92),
    ]

    class FakeWebSocket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def __aiter__(self):
            for item in incoming:
                yield json.dumps(item, ensure_ascii=False)
            await asyncio.gather(finish(first), finish(second))
            raise asyncio.CancelledError

    async def scheduler(_api):
        await asyncio.Event().wait()

    monkeypatch.setattr(client.websockets, "connect", lambda *args, **kwargs: FakeWebSocket())
    monkeypatch.setattr(client, "OneBotAPI", lambda *args, **kwargs: api)
    monkeypatch.setattr(client, "build_ctx", lambda *args, **kwargs: None)
    monkeypatch.setattr(client, "_POST_SYNC_TASK", None)
    with pytest.raises(asyncio.CancelledError):
        await client._run_bot_loop(
            aisvc=aisvc, vision_skill=None, filesvc=SimpleNamespace(build_find_index=lambda: {}),
            state=None, perm=None, handin=SimpleNamespace(scheduler_loop=scheduler),
            calendar_service=SimpleNamespace(scheduler_loop=scheduler),
            email_notify_service=SimpleNamespace(scheduler_loop=scheduler),
            manuscript_reviews=reviews,
        )
    await client._POST_SYNC_TASK
    assert [part["text"] for part in first_gateway.inputs[0]["parts"]] == ["甲群的上文。", "#快讯# 甲群的稿件。"]
    assert [part["text"] for part in second_gateway.inputs[0]["parts"]] == ["乙群的上文。", "#快讯# 乙群的稿件。"]
    assert sorted(call.args[0] for call in api.send_group_msg.await_args_list) == [90, 91]
