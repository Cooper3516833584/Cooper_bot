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
from cooper_bot.modules.wechat_mp.media import MAX_UPLOAD_EDGE, MediaError, QQImageReader, WECHAT_UPLOAD_BYTES, prepare_image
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


@pytest.mark.parametrize("quick_news", [False, True])
def test_article_trailing_credits_are_grouped_after_body_images(quick_news):
    article = edited(
        TextBlock("正文一。\n来源：此处是正文中的引注"),
        ImageBlock(ImageRef("first")),
        TextBlock("正文二。\n\n活动地点：东操场\n\n笔者：甲\n审改：乙\n统筹：戊"),
        ImageBlock(ImageRef("last")),
        TextBlock("特邀审稿读者：丙&丁"),
    )
    html = render_article(article, {"first": "https://img/first", "last": "https://img/last"},
                          "https://img/tail", quick_news=quick_news)
    footer = ('text-align:center;font-size:14px;line-height:1.6;color:#b2b2b2;">笔者：甲<br />审改：乙'
              '<br />统筹：戊<br />特邀审稿读者：丙&amp;丁</p>')
    assert html.index("正文一。") < html.index("来源：此处是正文中的引注") < html.index("https://img/first")
    assert html.index("https://img/first") < html.index("正文二。") < html.index("活动地点：东操场")
    assert html.index("活动地点：东操场") < html.index("https://img/last")
    assert html.index("https://img/last") < html.index(footer) < html.index("https://img/tail")
    assert html.count("笔者：甲") == 1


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


@pytest.mark.asyncio
@pytest.mark.parametrize("url,download", [
    ("https://gchat.qpic.cn/verified-file", True),
    ("https://gchat.qpic.cn.invalid/file", False),
    ("file:///C:/invalid/photo.jpg", False),
])
async def test_private_image_attachment_uses_only_the_qq_file_url(monkeypatch, url, download):
    api = SimpleNamespace(call=AsyncMock(return_value={"status": "ok", "retcode": 0, "data": {"url": url}}))
    reader = QQImageReader()
    fetch = AsyncMock(return_value=b"file bytes")
    monkeypatch.setattr(reader, "_fetch", fetch)
    ref = ImageRef("1", url="https://ignored.invalid/file", file_id="verified-file", attachment_scope="private:52")

    if download:
        assert await reader.read(api, ref) == b"file bytes"
        fetch.assert_awaited_once_with(url)
    else:
        with pytest.raises(MediaError, match="无法从 QQ 获取图片附件"):
            await reader.read(api, ref)
        fetch.assert_not_awaited()
    api.call.assert_awaited_once_with("get_private_file_url", {"file_id": "verified-file"}, timeout=20.0)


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


@pytest.mark.parametrize("size", [(8960, 5040), (180, 3200)])
def test_large_pixel_dimensions_are_reduced_even_when_source_is_under_upload_byte_limit(size):
    raw = _image_bytes(size, mode="RGBA")
    assert len(raw) < WECHAT_UPLOAD_BYTES
    prepared = prepare_image(raw, "chart.png", attachment=True)
    assert prepared.size < WECHAT_UPLOAD_BYTES
    with Image.open(BytesIO(prepared.data)) as image:
        assert max(image.size) <= MAX_UPLOAD_EDGE
        assert image.width / image.height == pytest.approx(size[0] / size[1], rel=0.01)
        assert image.mode == "RGBA"


def test_animated_and_corrupt_images_are_rejected():
    frames = [Image.new("RGB", (16, 16), color=(i * 40, 0, 0)) for i in range(3)]
    buf = BytesIO()
    frames[0].save(buf, format="GIF", save_all=True, append_images=frames[1:])
    with pytest.raises(MediaError, match="动图"):
        prepare_image(buf.getvalue(), "a.gif")
    with pytest.raises(MediaError):
        prepare_image(b"not an image", "x.jpg")
