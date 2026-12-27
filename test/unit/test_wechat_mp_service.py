from __future__ import annotations

from asyncio import CancelledError
import hashlib
from io import BytesIO
import json
from types import SimpleNamespace

from PIL import Image
import pytest

from cooper_bot.modules.wechat_mp import service as service_module
from cooper_bot.modules.wechat_mp.api import WeChatError, WeChatOutcomeUnknown
from cooper_bot.modules.wechat_mp.editor import ArticleEditor, EditedArticle, UnsafeEditError
from cooper_bot.modules.wechat_mp.media import MediaError, QQImageReader
from cooper_bot.modules.wechat_mp.service import (
    COVER_FILENAME, TAIL_FILENAMES, UNKNOWN_DRAFT_TEXT, WeChatDraftService,
)


def ok(data):
    return {"status": "ok", "retcode": 0, "data": data}


def image_bytes():
    buffer = BytesIO()
    Image.new("RGB", (40, 30), (30, 90, 180)).save(buffer, format="JPEG")
    return buffer.getvalue()


def make_assets(tmp_path):
    asset_dir = tmp_path / "assets"
    asset_dir.mkdir(parents=True)
    for name in (COVER_FILENAME, *TAIL_FILENAMES.values()):
        (asset_dir / name).write_bytes(image_bytes())
    return asset_dir


def response_for(parts):
    return {"status": "ok", "retcode": 0, "data": {"messages": [{"data": {"content": parts}, "type": "node"}]}}


class FakeAPI:
    app_id = "wx-test"

    def __init__(self, messages=None):
        self.messages = messages or [
            {"type": "text", "data": {"text": "#快讯# 【第一篇】\n第一篇正文。\n\n第二段。"}},
            {"type": "text", "data": {"text": "#快讯# 【第二篇】\n第二篇正文。"}},
        ]
        self.calls = []
        self.images = []
        self.drafts = []
        self.cover_uploads = 0
        self.closed = False
        self.add_error = None
        self.source_group_id = 90

    async def call(self, action, params, timeout=8.0):
        self.calls.append((action, params))
        if action == "get_msg":
            return ok({"message_id": params["message_id"], "user_id": 8, "self_id": 2,
                       "message_type": "group" if self.source_group_id else "private", "group_id": self.source_group_id,
                       "message": [{"type": "forward", "data": {"id": "forward-1"}}]})
        if action == "get_forward_msg":
            return response_for(self.messages)
        return None

    async def upload_permanent_image(self, data, filename, content_type):
        self.cover_uploads += 1
        return "cover-media"

    async def upload_image(self, data, filename, content_type):
        self.images.append((len(data), filename, content_type))
        return f"https://mmbiz.qpic.cn/body-{len(self.images)}"

    async def add_draft(self, article):
        self.calls.append(("draft/add", article))
        self.drafts.append(article)
        if isinstance(self.add_error, Exception):
            raise self.add_error
        return f"draft-{len(self.drafts)}"

    async def close(self):
        self.closed = True


class FakeEditor:
    def __init__(self):
        self.calls = []

    def edit(self, article):
        self.calls.append(article.title)
        if article.title == "长标题":
            return EditedArticle("一" * 40, article.blocks, "摘要。", "blue", False)
        if article.title == "空摘要":
            return EditedArticle(article.title, article.blocks, "", "blue", False)
        if article.title == "危险修改":
            raise UnsafeEditError("no")
        tail = "yellow" if article.title == "第二篇" else "blue"
        return EditedArticle(article.title, article.blocks, f"{article.title}摘要。", tail, False)


class FakeReader:
    def __init__(self, fail=False):
        self.fail = fail
        self.refs = []

    async def read(self, api, image):
        self.refs.append(image.ref)
        if self.fail:
            raise MediaError("无法取得配图")
        return image_bytes()


def make_service(tmp_path, api=None, reader=None, editor=None, max_jobs=500, allowed_group_ids=(90,)):
    api = api or FakeAPI()
    log = SimpleNamespace(info=lambda *_: None, warning=lambda *_: None)
    service = WeChatDraftService(
        log, gateway=SimpleNamespace(), api=api, asset_dir=make_assets(tmp_path),
        state_path=tmp_path / "state" / "state.json", reader=reader or FakeReader(),
        editor=editor or FakeEditor(), max_state_jobs=max_jobs, allowed_group_ids=allowed_group_ids,
    )
    return service, api


def command_event(text="/wechat"):
    return {
        "post_type": "message", "message_type": "group", "message_id": "m1", "self_id": 2,
        "group_id": 90, "user_id": 8,
        "message": [
            {"type": "reply", "data": {"id": "root"}},
            {"type": "at", "data": {"qq": "2"}},
            {"type": "text", "data": {"text": text}},
        ],
    }


def context(level=2):
    return SimpleNamespace(scene="group", group_id=90, user_id=8, nickname="tester", card="", level=level)


class Recorder:
    def __init__(self):
        self.messages = []

    async def __call__(self, api, ctx, text, logsvc):
        self.messages.append(text)


@pytest.mark.parametrize("scene,group_id,allowed", [
    ("group", 90, True), ("group", 91, True), ("group", 92, False), ("private_friend", None, True),
])
@pytest.mark.asyncio
async def test_group_draft_command_requires_enabled_manuscript_review(tmp_path, scene, group_id, allowed):
    service, api = make_service(tmp_path, allowed_group_ids=(90, 91))
    ctx = context()
    ctx.scene, ctx.group_id = scene, group_id
    evt = command_event()
    evt["message_type"] = "group" if group_id is not None else "private"
    evt["group_id"] = group_id
    api.source_group_id = group_id
    reply = Recorder()
    await service.handle_command(api, ctx, evt, "", reply=reply, logsvc=None)
    await service.wait_idle()

    if allowed:
        assert len(api.drafts) == 2
        assert "已生成公众号草稿" in reply.messages[-1]
    else:
        assert not api.calls
        assert reply.messages == ["本群未开启审稿功能，不能使用 /wechat。"]


@pytest.mark.asyncio
async def test_draft_per_article_styles_assets_cover_reuse_and_idempotent_replay(tmp_path):
    service, api = make_service(tmp_path)
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply,
                                 logsvc=SimpleNamespace(log=SimpleNamespace(info=lambda *_: None)))
    await service.wait_idle()
    assert reply.messages[0] == "已收到，正在排版公众号稿件。"
    assert len(api.drafts) == 2
    first, second = api.drafts
    assert first["title"] == "快讯 | 第一篇" and second["title"] == "快讯 | 第二篇"
    assert all(item["author"] == "喻家山下" and item["thumb_media_id"] == "cover-media" for item in api.drafts)
    assert "font-size:17px" in first["content"] and "color:#000000" in first["content"]
    assert "font-size:14px" in first["content"] and "color:#b2b2b2" in first["content"]
    assert "编辑：" in first["content"] and api.images
    assert len(reply.messages) == 3
    assert "已生成公众号草稿，草稿ID：draft-1" in reply.messages[1]
    assert "已生成公众号草稿，草稿ID：draft-2" in reply.messages[2]
    assert api.cover_uploads == 1
    state_text = (tmp_path / "state" / "state.json").read_text(encoding="utf-8")
    assert "第一篇正文" not in state_text and "draft-1" in state_text

    added = len(api.drafts)
    await service.handle_command(api, context(), command_event(), "", reply=reply,
                                 logsvc=SimpleNamespace(log=SimpleNamespace(info=lambda *_: None)))
    await service.wait_idle()
    assert len(api.drafts) == added
    assert "此前已生成公众号草稿，草稿ID：draft-1" in reply.messages[-1]
    assert "此前已生成公众号草稿，草稿ID：draft-2" in reply.messages[-1]


@pytest.mark.asyncio
async def test_unknown_draft_is_never_retried_after_repeated_command(tmp_path):
    class UnknownAPI(FakeAPI):
        def __init__(self):
            super().__init__(messages=[{"type": "text", "data": {"text": "#快讯# 【唯一一篇】\n正文。"}}])

        async def add_draft(self, article):
            self.drafts.append(article)
            self.add_error = WeChatOutcomeUnknown("draft_add", "timeout")
            raise self.add_error

    api = UnknownAPI()
    service, _ = make_service(tmp_path, api=api)
    reply = Recorder()
    for _ in range(2):
        await service.handle_command(api, context(), command_event(), "", reply=reply,
                                     logsvc=SimpleNamespace(log=SimpleNamespace(info=lambda *_: None)))
        await service.wait_idle()
    assert len(api.drafts) == 1
    assert UNKNOWN_DRAFT_TEXT in reply.messages[-1]


@pytest.mark.asyncio
async def test_draft_retries_only_failed_submission_and_replies_before_next_article(tmp_path, monkeypatch):
    service, api = make_service(tmp_path)
    reply = Recorder()
    sleeps = []
    original_add = api.add_draft

    async def record_sleep(seconds):
        sleeps.append(seconds)
        assert len(reply.messages) == 1

    async def add_draft(article):
        if len(api.drafts) == 3:
            assert "已生成公众号草稿，草稿ID：draft-3" in reply.messages[-1]
        api.add_error = {
            0: WeChatError("draft_add", "connection_error"),
            1: WeChatError("draft_add", 40164),
        }.get(len(api.drafts))
        return await original_add(article)

    monkeypatch.setattr(service_module.asyncio, "sleep", record_sleep)
    api.add_draft = add_draft
    await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
    await service.wait_idle()

    assert sleeps == [2, 2]
    assert api.drafts[0] == api.drafts[1] == api.drafts[2]
    assert api.cover_uploads == 1 and len(api.images) == 2
    assert len(reply.messages) == 3 and "草稿ID：draft-4" in reply.messages[-1]


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_during_wait", [False, True])
async def test_failed_draft_stops_at_retry_limit_or_cancellation(tmp_path, monkeypatch, cancel_during_wait):
    api = FakeAPI(messages=[{"type": "text", "data": {"text": "#快讯# 【唯一一篇】\n正文。"}}])
    api.add_error = WeChatError("draft_add", -1)
    service, _ = make_service(tmp_path, api=api)
    reply = Recorder()
    sleeps = []

    async def record_sleep(seconds):
        sleeps.append(seconds)
        if cancel_during_wait:
            raise CancelledError

    monkeypatch.setattr(service_module.asyncio, "sleep", record_sleep)
    await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
    await service.wait_idle()

    assert len(api.drafts) == (1 if cancel_during_wait else 21)
    assert sleeps == [2] * (1 if cancel_during_wait else 20)
    assert all("已生成公众号草稿" not in message for message in reply.messages)
    state = json.loads(service.state_path.read_text(encoding="utf-8"))
    assert next(iter(state["jobs"].values()))["articles"]["1"]["status"] == "failed"


@pytest.mark.asyncio
async def test_retries_whitelist_rejection_during_initial_cover_upload(tmp_path, monkeypatch):
    service, api = make_service(tmp_path)
    upload = api.upload_permanent_image
    wait = []

    async def upload_cover(*args):
        if not wait:
            raise WeChatError("token", 40164)
        return await upload(*args)

    async def record_sleep(seconds):
        wait.append(seconds)

    api.upload_permanent_image = upload_cover
    monkeypatch.setattr(service_module.asyncio, "sleep", record_sleep)
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
    await service.wait_idle()
    assert wait == [2] and len(api.drafts) == 2
    assert "已生成公众号草稿，草稿ID：draft-1" in reply.messages[1]


@pytest.mark.asyncio
async def test_partial_failure_does_not_block_other_article_and_only_retries_failed(tmp_path):
    api = FakeAPI(messages=[
        {"type": "text", "data": {"text": "#快讯# 【空摘要】\n正文。"}},
        {"type": "text", "data": {"text": "#快讯# 【正常】\n正文。"}},
    ])
    service, _ = make_service(tmp_path, api=api)
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply,
                                 logsvc=SimpleNamespace(log=SimpleNamespace(info=lambda *_: None)))
    await service.wait_idle()
    assert len(api.drafts) == 1 and api.drafts[0]["title"] == "快讯 | 正常"
    assert "摘要为空" in reply.messages[-1]
    await service.handle_command(api, context(), command_event(), "", reply=reply,
                                 logsvc=SimpleNamespace(log=SimpleNamespace(info=lambda *_: None)))
    await service.wait_idle()
    assert len(api.drafts) == 1
    assert "此前已生成公众号草稿" in reply.messages[-1]
    assert "摘要为空" in reply.messages[-1]


@pytest.mark.asyncio
async def test_long_headline_is_shortened_but_kept_in_body(tmp_path):
    api = FakeAPI(messages=[{"type": "text", "data": {"text": "#快讯# 【长标题】\n正文。"}}])
    service, _ = make_service(tmp_path, api=api)
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
    await service.wait_idle()

    draft, = api.drafts
    assert draft["title"] == "快讯 | " + "一" * 26 + "…"
    assert "一" * 40 in draft["content"] and "正文。" in draft["content"]
    assert "原标题保留在正文" in reply.messages[-1]


@pytest.mark.asyncio
async def test_missing_image_and_unsafe_edit_create_no_draft(tmp_path):
    api = FakeAPI(messages=[{"type": "text", "data": {"text": "#快讯# 【危险修改】\n正文。"}}])
    service, _ = make_service(tmp_path, api=api)
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply,
                                 logsvc=SimpleNamespace(log=SimpleNamespace(info=lambda *_: None)))
    await service.wait_idle()
    assert not api.drafts and "已拒绝本篇" in reply.messages[-1]

    api2 = FakeAPI(messages=[{"type": "text", "data": {"text": "#快讯# 【有图】\n正文。"}},
                             {"type": "image", "data": {"url": "https://img/1"}}])
    service2, _ = make_service(tmp_path / "b", api=api2, reader=FakeReader(fail=True))
    reply2 = Recorder()
    await service2.handle_command(api2, context(), command_event(), "", reply=reply2,
                                  logsvc=SimpleNamespace(log=SimpleNamespace(info=lambda *_: None)))
    await service2.wait_idle()
    assert not api2.drafts and "无法取得配图" in reply2.messages[-1]


@pytest.mark.asyncio
async def test_inline_image_is_uploaded_and_placed_before_editor_and_tail(tmp_path):
    byline = "（喻家山下编辑甲综合学校官网）"
    api = FakeAPI(messages=[
        {"type": "text", "data": {"text": f"#快讯# 【图文】\n第一段。\n{byline}"}},
        {"type": "image", "data": {"url": "https://img/1", "name": "photo.jpg"}},
    ])
    gateway = SimpleNamespace(chat=lambda *_, **kwargs: json.dumps({
        "digest": "摘要。", "tail": "blue", "byline": {"original": byline, "editors": ["甲"], "source": "学校官网"},
    }))
    service, _ = make_service(tmp_path, api=api, editor=ArticleEditor(gateway))
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply,
                                 logsvc=SimpleNamespace(log=SimpleNamespace(info=lambda *_: None)))
    await service.wait_idle()
    assert len(api.drafts) == 1
    content = api.drafts[0]["content"]
    assert "第一段。" in content and "编辑：甲<br />来源：学校官网" in content
    assert byline not in content
    assert content.index("第一段。") < content.index("https://mmbiz.qpic.cn/body-1") < content.index("编辑：")
    assert content.index("编辑：") < content.index("https://mmbiz.qpic.cn/body-2")
    assert len(api.images) == 2


@pytest.mark.asyncio
async def test_permission_usage_no_tag_and_disabled_path_never_schedule(tmp_path):
    service, api = make_service(tmp_path)
    reply = Recorder()
    log = SimpleNamespace(log=SimpleNamespace(info=lambda *_: None))
    await service.handle_command(api, context(level=1), command_event(), "", reply=reply, logsvc=log)
    assert "权限不足" in reply.messages[-1] and not api.calls
    await service.handle_command(api, context(), command_event(), "extra", reply=reply, logsvc=log)
    assert "用法" in reply.messages[-1] and not api.calls
    await service.handle_command(api, context(), {"message": []}, "", reply=reply, logsvc=log)
    assert "用法" in reply.messages[-1]

    no_tag = FakeAPI(messages=[{"type": "text", "data": {"text": "普通闲聊，没有标签"}}])
    service2, _ = make_service(tmp_path / "b", api=no_tag)
    await service2.handle_command(no_tag, context(), command_event(), "", reply=reply, logsvc=log)
    await service2.wait_idle()
    assert "没有找到" in reply.messages[-1] and not no_tag.drafts


def text_part(text):
    return {"type": "text", "data": {"text": text}}


def picture_part(name, *, as_file=False):
    if as_file:
        return {"type": "file", "data": {"file": name, "file_id": name, "file_size": "100",
                                           "url": "https://untrusted.invalid/unused"}}
    return {"type": "image", "data": {"file": name, "url": f"https://gchat.qpic.cn/{name}"}}


class SampleAPI(FakeAPI):
    def __init__(self, nodes, *, direct=False):
        super().__init__()
        self.nodes = nodes
        self.direct = direct

    async def call(self, action, params, timeout=8.0):
        if action == "get_group_file_url":
            self.calls.append((action, params))
            return ok({"url": f"https://gchat.qpic.cn/{params['file_id']}"})
        response = await super().call(action, params, timeout=timeout)
        if action == "get_msg" and self.direct:
            response["data"]["message"] = self.nodes[0]
        if action == "get_forward_msg":
            return ok({"messages": [{"message": node} for node in self.nodes]})
        return response


@pytest.mark.asyncio
@pytest.mark.parametrize("nodes,title,lines", [
    ([[picture_part("morning.jpg")], [text_part("评论区：文字来自群友")],
      [text_part("#早安华中大#\n\n晨光照在长阶上\n树影落进窗里\n\n今日编辑：甲")]],
     "晨光照在长阶上", "晨光照在长阶上<br />树影落进窗里"),
    ([[text_part("#在这个冬日# 【冬日活动】\n\n活动安排\n一、领取卡片\n二、写下心愿\n\n策划：甲\n美工：乙")]],
     "冬日活动", "活动安排<br />一、领取卡片<br />二、写下心愿"),
    ([[text_part("【访客指引】\n\n从校门进入，按编号 <3 的标记行走。\nhttps://example.test/?x=1&y=2")]],
     "访客指引", "编号 &lt;3 的标记行走。<br />https://example.test/?x=1&amp;y=2"),
])
async def test_media_group_shapes_keep_original_lines(tmp_path, nodes, title, lines):
    api = SampleAPI(nodes, direct=title == "访客指引")
    model_calls = []
    gateway = SimpleNamespace(chat=lambda *a, **kw: model_calls.append(a))
    service, _ = make_service(tmp_path, api=api, editor=ArticleEditor(gateway))
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
    await service.wait_idle()

    draft, = api.drafts
    assert draft["title"] == title and draft["digest"] and lines in draft["content"]
    assert "快讯 |" not in draft["title"] and "评论区" not in draft["content"]
    assert not model_calls
    if title == "晨光照在长阶上":
        assert draft["content"].index("body-1") < draft["content"].index(lines)
        assert "今日编辑：甲" in draft["content"]


@pytest.mark.asyncio
async def test_snow_gallery_uses_both_qq_images_and_jpg_file_nodes_in_order(tmp_path, monkeypatch):
    nodes = [[picture_part(f"snow-{i}.jpg", as_file=i < 7)] for i in range(9)]
    nodes += [[text_part("#雪在华中大# 【雪地图库】\n九张照片。")], [text_part("📷：甲、乙")]]
    api = SampleAPI(nodes)
    downloaded = []

    async def fetch(url):
        downloaded.append(url.rsplit("/", 1)[1])
        buffer = BytesIO()
        Image.new("RGB", (40, 30), (len(downloaded) * 20, 80, 130)).save(buffer, format="JPEG")
        return buffer.getvalue()

    reader = QQImageReader()
    monkeypatch.setattr(reader, "_fetch", fetch)
    service, _ = make_service(tmp_path, api=api, reader=reader)
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
    await service.wait_idle()

    assert downloaded == [f"snow-{i}.jpg" for i in range(9)]
    assert [params for action, params in api.calls if action == "get_group_file_url"] == [
        {"group_id": 90, "file_id": f"snow-{i}.jpg"} for i in range(7)
    ]
    draft, = api.drafts
    assert draft["title"] == "雪地图库"
    assert draft["content"].index('body-9"') < draft["content"].index("九张照片。")
    assert "📷：甲、乙" in draft["content"]


@pytest.mark.asyncio
@pytest.mark.parametrize("actual_format,creates_draft", [("PNG", True), ("GIF", False)])
async def test_data_column_requires_a_real_png_or_jpeg_attachment(tmp_path, monkeypatch, actual_format, creates_draft):
    api = SampleAPI([[text_part("#数据华中大# 【校园调查】\n统计结果见图。"),
                      picture_part("chart.png", as_file=True)]])
    reader = QQImageReader()

    async def fetch(url):
        assert url == "https://gchat.qpic.cn/chart.png"
        buffer = BytesIO()
        Image.new("RGB", (40, 30)).save(buffer, format=actual_format)
        return buffer.getvalue()

    monkeypatch.setattr(reader, "_fetch", fetch)
    service, _ = make_service(tmp_path, api=api, reader=reader)
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
    await service.wait_idle()

    if creates_draft:
        assert len(api.drafts) == 1 and api.images[0][2] == "image/png"
        assert api.drafts[0]["content"].index("统计结果见图。") < api.drafts[0]["content"].index('body-1"')
    else:
        assert not api.drafts and not api.images and not api.cover_uploads
        assert "第 1 张配图" in reply.messages[-1]


@pytest.mark.asyncio
async def test_mixed_package_preserves_legacy_quick_news_state_key(tmp_path):
    api = SampleAPI([[text_part("#晚安华中大#\n\n灯火落在湖边。\n\n今日编辑：甲")],
                     [text_part("#快讯# 【旧快讯】\n迁移前已生成的正文。")]])
    service, _ = make_service(tmp_path, api=api)
    old_job = hashlib.sha256(b"wx-test\nroot").hexdigest()
    await service._set_article_status(old_job, "1", "done", media_id="original-1")
    reply = Recorder()
    for _ in range(2):
        await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
        await service.wait_idle()

    assert [draft["title"] for draft in api.drafts] == ["灯火落在湖边。"]
    assert "此前已生成公众号草稿，草稿ID：original-1" in reply.messages[-1]
    assert "此前已生成公众号草稿，草稿ID：draft-1" in reply.messages[-1]


@pytest.mark.asyncio
async def test_cross_group_quote_is_rejected_before_expanding_or_downloading(tmp_path):
    api = SampleAPI([[text_part("#关注# 【别群稿件】\n正文。"), picture_part("photo.jpg", as_file=True)]])
    api.source_group_id = 91
    service, _ = make_service(tmp_path, api=api, allowed_group_ids=(90, 91))
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
    await service.wait_idle()

    assert [action for action, _ in api.calls] == ["get_msg"]
    assert "当前会话" in reply.messages[-1]


@pytest.mark.asyncio
async def test_ambiguous_image_between_two_articles_does_not_block_other_article(tmp_path):
    api = SampleAPI([[text_part("#关注# 【前篇】\n正文。")], [picture_part("unassigned.jpg")],
                     [text_part("#慢讯# 【后篇】\n正文。")], [text_part("#专题# 【独立篇】\n正文。")]])
    reader = FakeReader()
    service, _ = make_service(tmp_path, api=api, reader=reader)
    reply = Recorder()
    await service.handle_command(api, context(), command_event(), "", reply=reply, logsvc=None)
    await service.wait_idle()

    assert [draft["title"] for draft in api.drafts] == ["独立篇"]
    assert not reader.refs
    assert reply.messages[-1].count("附件归属不明确") == 2
