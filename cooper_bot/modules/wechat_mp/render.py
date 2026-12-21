"""Render the fixed, inline-only WeChat HTML shell for a quick-news article."""
from __future__ import annotations

import html
import re

from .content import ImageBlock, TextBlock
from .editor import AUTHOR, EDITOR_LINE, EditedArticle, MAX_AUTHOR_CHARS, MAX_DIGEST_CHARS, MAX_TITLE_CHARS, TITLE_PREFIX


BODY_STYLE = "font-size:17px;line-height:1.75;color:#000000;"
PARAGRAPH_STYLE = "margin:0 0 30px;font-size:17px;line-height:1.75;color:#000000;"
IMAGE_WRAPPER_STYLE = "margin:0 0 30px;text-align:center;"
IMAGE_STYLE = "display:block;width:100%;height:auto;margin:0 auto;"
EDITOR_STYLE = "margin:0 0 30px;text-align:center;font-size:14px;line-height:1.6;color:#b2b2b2;"
TAIL_STYLE = "margin:0;text-align:center;"
MAX_CONTENT_CHARS = 20_000
MAX_CONTENT_BYTES = 1_000_000


class RenderError(ValueError):
    """A draft cannot be sent without violating WeChat draft constraints."""


def final_title(original_title: str) -> str:
    title = original_title.strip()
    limit = MAX_TITLE_CHARS - len(TITLE_PREFIX)
    if len(title) > limit:
        excerpt = title[:limit - 1]
        breaks = list(re.finditer(r"[，、；：。]", excerpt))
        if breaks and breaks[-1].start() >= limit // 3:
            excerpt = excerpt[:breaks[-1].start()]
        title = excerpt.rstrip(" ，、；：。！？…") + "…"
    return TITLE_PREFIX + title


def _validate_title(title: str) -> None:
    if len(title) > MAX_TITLE_CHARS:
        raise RenderError(f"标题超过 {MAX_TITLE_CHARS} 字，请缩短后重试")


def validate_article_fields(title: str, digest: str) -> None:
    _validate_title(title)
    if not digest or len(digest) > MAX_DIGEST_CHARS or "\n" in digest or "\r" in digest:
        raise RenderError(f"摘要为空、含换行或超过 {MAX_DIGEST_CHARS} 字")
    if len(AUTHOR) > MAX_AUTHOR_CHARS:
        raise RenderError("作者字段超过长度限制")


def render_article(article: EditedArticle, image_urls: dict[str, str], tail_url: str) -> str:
    parts = [f'<section style="{BODY_STYLE}">']
    for block in article.blocks:
        if isinstance(block, TextBlock):
            for paragraph in block.text.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
                paragraph = paragraph.strip()
                if paragraph:
                    parts.append(f'<p style="{PARAGRAPH_STYLE}">{html.escape(paragraph, quote=False)}</p>')
        elif isinstance(block, ImageBlock):
            url = image_urls.get(block.image.ref)
            if not url:
                raise RenderError("正文图片缺少微信上传后的地址")
            escaped = html.escape(url, quote=True)
            parts.append(
                f'<section style="{IMAGE_WRAPPER_STYLE}"><img src="{escaped}" style="{IMAGE_STYLE}" /></section>'
            )
    editor_footer = html.escape(EDITOR_LINE + "、".join(article.editors), quote=False)
    if article.source:
        editor_footer += "<br />" + html.escape("来源：" + article.source, quote=False)
    parts.append(f'<p style="{EDITOR_STYLE}">{editor_footer}</p>')
    if not tail_url:
        raise RenderError("缺少尾图地址")
    parts.append(
        f'<section style="{TAIL_STYLE}"><img src="{html.escape(tail_url, quote=True)}" style="{IMAGE_STYLE}" /></section>'
    )
    parts.append("</section>")
    return "".join(parts)


def validate_content(content: str) -> None:
    if len(content) >= MAX_CONTENT_CHARS:
        raise RenderError(f"正文 HTML 达到 {MAX_CONTENT_CHARS} 字符上限，请缩短后重试")
    if len(content.encode("utf-8")) >= MAX_CONTENT_BYTES:
        raise RenderError("正文 HTML 达到 1 MB 上限，请减少图片或缩短后重试")


def draft_article(title: str, digest: str, content: str, thumb_media_id: str) -> dict:
    """Exact field set sent as one article to WeChat draft/add."""
    validate_article_fields(title, digest)
    validate_content(content)
    if not isinstance(thumb_media_id, str) or not thumb_media_id:
        raise RenderError("缺少封面永久素材 ID")
    return {
        "title": title,
        "author": AUTHOR,
        "digest": digest,
        "content": content,
        "thumb_media_id": thumb_media_id,
    }
