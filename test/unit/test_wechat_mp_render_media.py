from __future__ import annotations

from io import BytesIO
import random
from types import SimpleNamespace
from unittest.mock import AsyncMock, call

from PIL import Image
import pytest

from cooper_bot.modules.wechat_mp.content import ImageBlock, ImageRef, TextBlock
from cooper_bot.modules.wechat_mp.editor import AUTHOR, EditedArticle
from cooper_bot.modules.wechat_mp import media
from cooper_bot.modules.wechat_mp.media import MediaError, QQImageReader, WECHAT_UPLOAD_BYTES, prepare_image
from cooper_bot.modules.wechat_mp.render import (
    RenderError, draft_article, final_title, render_article,
)


def edited(*blocks, tail="blue", editors=(), source=""):
    return EditedArticle("测试标题", tuple(blocks), "校园活动今日举行。", tail, False,
                         editors=editors, source=source)


def test_render_inline_styles_order_escaping_and_margins():
    article = edited(
        TextBlock("第一段 <script>alert(1)</script>"),
        ImageBlock(ImageRef("img1", url="x")),
        TextBlock("第二段 & 末尾"),
    )
    html = render_article(article, {"img1": "https://mmbiz.qpic.cn/a?x=1&y=2"}, "https://mmbiz.qpic.cn/tail")
    assert "font-size:17px" in html and "color:#000000" in html
    assert "font-size:14px" in html and "color:#b2b2b2" in html
    assert "margin:0 0 30px" in html
    assert 'text-align:center;font-size:14px;line-height:1.6;color:#b2b2b2;">编辑：' in html
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
    assert "https://mmbiz.qpic.cn/a?x=1&amp;y=2" in html
    assert html.index("第一段") < html.index("<img") < html.index("第二段") < html.index("编辑：") < html.rindex("<img")
    assert "测试标题" not in html and "快讯 |" not in html
    assert html.endswith("</section>") and html.rstrip().endswith("</section>")


def test_render_source_below_editor_with_same_centered_style():
    article = edited(TextBlock("活动举行。"), editors=("甲&乙",), source="学校<官网>")
    html = render_article(article, {}, "https://mmbiz.qpic.cn/tail")
    assert 'text-align:center;font-size:14px;line-height:1.6;color:#b2b2b2;">编辑：甲&amp;乙<br />来源：学校&lt;官网&gt;</p>' in html
    assert html.index("活动举行。") < html.index("编辑：") < html.index("来源：") < html.index("<img")


def test_title_prefix_and_length_limit():
    assert final_title("校园活动举行") == "快讯 | 校园活动举行"
    title = final_title("一" * 27)
    assert len(title) == 32
    payload = draft_article(title, "摘要。", "<p>正文</p>", "cover-media")
    assert payload["title"] == title
    assert final_title("一" * 28) == "快讯 | " + "一" * 26 + "…"
    with pytest.raises(RenderError):
        draft_article("快讯 | " + "一" * 28, "摘要。", "<p>正文</p>", "cover-media")


@pytest.mark.asyncio
async def test_qq_reader_refreshes_expired_group_image_or_uses_napcat(monkeypatch):
    old = "https://gchat.qpic.cn/download?fileid=example&rkey=expired"
    fresh = "https://gchat.qpic.cn/download?fileid=example&rkey=fresh"
    cache = "https://img.example.invalid/cached"
    reader = QQImageReader()
    api = SimpleNamespace(call=AsyncMock(return_value={"status": "ok", "retcode": 0, "data": {"url": cache}}))
    refresh = AsyncMock(return_value=fresh)
    monkeypatch.setattr(media, "_refresh_qq_group_image_url", refresh)
    fetch = AsyncMock(side_effect=[MediaError("过期"), MediaError("下载失败"), b"image"])
    monkeypatch.setattr(reader, "_fetch", fetch)

    assert await reader.read(api, ImageRef("1", url=old, file="pic")) == b"image"
    refresh.assert_awaited_once_with(api, old)
    api.call.assert_awaited_once_with("get_image", {"file": "pic"}, timeout=20.0)
    assert fetch.await_args_list == [call(old), call(fresh), call(cache)]


def test_draft_payload_has_fixed_author_and_only_expected_fields():
    content = render_article(edited(TextBlock("正文。")), {}, "https://mmbiz.qpic.cn/tail")
    payload = draft_article("快讯 | 标题", "摘要。", content, "cover-media")
    assert payload["author"] == AUTHOR == "喻家山下"
    assert payload["title"] == "快讯 | 标题"
    assert set(payload) == {"title", "author", "digest", "content", "thumb_media_id"}
    with pytest.raises(RenderError):
        draft_article("快讯 | 标题", "", content, "cover")


def _image_bytes(size, mode="RGB", fmt="PNG", noise=False):
    image = Image.new(mode, size, (30, 90, 180) if mode == "RGB" else (30, 90, 180, 220))
    if noise:
        data = random.Random(7).randbytes(size[0] * size[1] * len(image.getbands()))
        image = Image.frombytes(mode, size, data)
    buffer = BytesIO()
    image.save(buffer, format=fmt)
    return buffer.getvalue()


def test_small_png_and_jpeg_pass_through_and_large_png_is_prepared_below_limit():
    small = _image_bytes((80, 40), fmt="PNG")
    result = prepare_image(small, "a.png")
    assert result.data == small and result.content_type == "image/png"
    jpeg = _image_bytes((80, 40), fmt="JPEG")
    assert prepare_image(jpeg, "a.png").content_type == "image/jpeg"
    large = _image_bytes((1800, 1200), fmt="PNG", noise=True)
    assert len(large) > WECHAT_UPLOAD_BYTES
    prepared = prepare_image(large, "大图.png")
    assert len(prepared.data) < WECHAT_UPLOAD_BYTES
    assert prepared.content_type in ("image/png", "image/jpeg")
    with Image.open(BytesIO(prepared.data)) as image:
        assert image.width > 0 and image.height > 0


def test_animated_and_corrupt_images_are_rejected():
    frames = [Image.new("RGB", (16, 16), color=(i * 40, 0, 0)) for i in range(3)]
    buf = BytesIO()
    frames[0].save(buf, format="GIF", save_all=True, append_images=frames[1:])
    with pytest.raises(MediaError, match="动图"):
        prepare_image(buf.getvalue(), "a.gif")
    with pytest.raises(MediaError):
        prepare_image(b"not an image", "x.jpg")
