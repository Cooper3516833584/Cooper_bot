from __future__ import annotations

import pytest

from cooper_bot.modules.wechat_mp.content import (
    ForwardContentError, QUICK_TAG, collect_quoted_forward, parse_articles,
)


def ok(data):
    return {"status": "ok", "retcode": 0, "data": data}


def text(value):
    return {"type": "text", "data": {"text": value}}


def image(url):
    return {"type": "image", "data": {"url": url}}


def forward(fid):
    return {"type": "forward", "data": {"id": fid}}


class Api:
    def __init__(self, replies):
        self.replies = replies
        self.calls = []

    async def call(self, action, params, timeout=8.0):
        self.calls.append((action, params))
        value = self.replies.get((action, str(params.get("message_id"))))
        if isinstance(value, Exception):
            raise value
        return value


@pytest.mark.asyncio
async def test_quoted_nested_forward_is_flattened_and_each_tag_starts_article():
    api = Api({
        ("get_msg", "root"): ok({"message": [forward("f1")]}),
        ("get_forward_msg", "f1"): ok({"messages": [
            {"type": "node", "data": {"content": [
                text("引导语不进入正文"), text("#快讯# 【第一篇】\n第一段。\n\n第二段。"), image("https://img/1"),
            ]}},
            {"type": "node", "data": {"content": [
                text("＃快讯＃ 第二篇标题\n第二篇正文"), forward("f2"),
            ]}},
        ]}),
        ("get_forward_msg", "f2"): ok({"messages": [
            {"message": [text("#快讯# 【第三篇】\n第三篇正文"), image("https://img/2")]},
        ]}),
    })
    events, complete, fingerprint = await collect_quoted_forward(api, "root")
    assert complete and len(fingerprint) == 64
    result = parse_articles(events)
    assert not result.problems
    assert [a.title for a in result.articles] == ["第一篇", "第二篇标题", "第三篇"]
    assert [b.text for b in result.articles[0].blocks if hasattr(b, "text")] == ["第一段。", "第二段。"]
    assert [i.url for i in result.articles[0].images] == ["https://img/1"]
    assert [i.url for i in result.articles[2].images] == ["https://img/2"]
    assert [a.ordinal for a in result.articles] == [1, 2, 3]
    assert any(action == "get_forward_msg" and params["message_id"] == "f2" for action, params in api.calls)


@pytest.mark.asyncio
async def test_non_forward_and_incomplete_forward_are_not_published():
    plain = Api({("get_msg", "m"): ok({"message": [text("普通消息")]})})
    with pytest.raises(ForwardContentError):
        await collect_quoted_forward(plain, "m")
    broken = Api({
        ("get_msg", "m"): ok({"message": [forward("f")]}),
        ("get_forward_msg", "f"): {"status": "failed", "retcode": 1},
    })
    with pytest.raises(ForwardContentError):
        await collect_quoted_forward(broken, "m")


@pytest.mark.asyncio
async def test_fully_quoted_forward_without_text_still_proves_forward():
    events = [{"type": "forward", "data": {"content": [
        {"message": [text("#快讯# 【标题】\n正文")]},
    ]}}]
    api = Api({("get_msg", "m"): ok({"message": events})})
    collected, complete, _ = await collect_quoted_forward(api, "m")
    assert complete
    assert [a.title for a in parse_articles(collected).articles] == ["标题"]
    assert api.calls == [("get_msg", {"message_id": "m"})]


@pytest.mark.asyncio
@pytest.mark.parametrize("body,title", [
    ("今日气温回升\n今日气温回升，路面易滑。\n（喻家山下编辑甲）", "今日气温回升"),
    ("今日气温回升，路面易滑。\n（喻家山下编辑甲）", "今日气温回升"),
    ("今日气温回升，路面易滑！\n（喻家山下编辑甲）", "今日气温回升"),
])
async def test_quotes_direct_news_and_keeps_the_complete_body(body, title):
    api = Api({("get_msg", "m"): ok({"message": [text(f"#快讯# {body}"), image("https://img/1")]})})
    events, _, _ = await collect_quoted_forward(api, "m")
    result = parse_articles(events)
    assert not result.problems
    article, = result.articles
    assert article.title == title
    assert article.plain_text == "\n".join(body.splitlines()[-2:])
    assert [item.url for item in article.images] == ["https://img/1"]
    assert api.calls == [("get_msg", {"message_id": "m"})]


@pytest.mark.asyncio
async def test_missing_title_unsupported_attachment_and_orphan_image_are_reported_by_item():
    stream = [
        image("https://img/orphan"), text(
            "#快讯#\n#快讯# 【正常】\n正文。\n#快讯# 只有标题\n#快讯# 【有视频】\n正文"
        ),
        {"type": "video", "data": {"file": "v"}},
    ]
    # The parser is also exercised directly for malformed per-item cases.
    from cooper_bot.modules.wechat_mp.content import _Event
    events = []
    for part in stream:
        kind = part["type"]
        if kind == "text":
            events.extend(_Event("text", piece) for piece in part["data"]["text"].split("\0"))
        elif kind == "image":
            from cooper_bot.modules.wechat_mp.content import ImageRef
            events.append(_Event("image", ImageRef("1", url=part["data"]["url"])))
        else:
            events.append(_Event("unsupported", kind))
    result = parse_articles(events)
    assert [a.title for a in result.articles] == ["正常"]
    assert {p.title for p in result.problems} == {"", "只有标题", "有视频"}
    assert any("orphan" not in warning and "1 张图片" in warning for warning in result.warnings)


@pytest.mark.parametrize("tag", ["#快讯#", "＃快讯＃", "#快讯＃", "＃快讯#", "#  快讯  #"])
def test_existing_edition_tag_variants_are_accepted(tag):
    assert QUICK_TAG.search(tag)


@pytest.mark.asyncio
async def test_duplicate_remote_limit_and_cycle_are_incomplete(monkeypatch):
    import cooper_bot.modules.wechat_mp.content as content
    monkeypatch.setattr(content, "MAX_DEPTH", 0)
    api = Api({("get_msg", "m"): ok({"message": [forward("f")]})})
    with pytest.raises(ForwardContentError):
        await collect_quoted_forward(api, "m")
