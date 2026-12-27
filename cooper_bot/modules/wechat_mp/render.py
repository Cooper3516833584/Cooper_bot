"""Render the fixed, inline-only WeChat HTML shell for a quick-news article."""
from __future__ import annotations

import html
import re

from .content import Block, ImageBlock, TextBlock
from .draft_content import is_credit
from .editor import AUTHOR, EDITOR_LINE, EditedArticle, MAX_AUTHOR_CHARS, MAX_DIGEST_CHARS, MAX_TITLE_CHARS, TITLE_PREFIX


BODY_STYLE = "font-size:17px;line-height:1.75;color:#000000;"
PARAGRAPH_STYLE = "margin:0 0 30px;font-size:17px;line-height:1.75;color:#000000;"
IMAGE_WRAPPER_STYLE = "margin:0 0 30px;text-align:center;"
IMAGE_STYLE = "display:block;width:100%;height:auto;margin:0 auto;"
EDITOR_STYLE = "margin:0 0 30px;text-align:center;font-size:14px;line-height:1.6;color:#b2b2b2;"
TAIL_STYLE = "margin:0;text-align:center;"
MAX_CONTENT_CHARS = 20_000
MAX_CONTENT_BYTES = 1_000_000
_CREDIT_FIELD = re.compile(r"^[\u3400-\u9fff、/／]{1,12}[ \t]*[：:]\s*\S")


class RenderError(ValueError):
    """A draft cannot be sent without violating WeChat draft constraints."""


def final_title(original_title: str, *, quick_news: bool = True) -> str:
    title = original_title.strip()
    prefix = TITLE_PREFIX if quick_news else ""
    limit = MAX_TITLE_CHARS - len(prefix)
    if len(title) > limit:
        excerpt = title[:limit - 1]
        breaks = list(re.finditer(r"[，、；：。]", excerpt))
        if breaks and breaks[-1].start() >= limit // 3:
            excerpt = excerpt[:breaks[-1].start()]
        title = excerpt.rstrip(" ，、；：。！？…") + "…"
    return prefix + title


def _validate_title(title: str) -> None:
    if len(title) > MAX_TITLE_CHARS:
        raise RenderError(f"标题超过 {MAX_TITLE_CHARS} 字，请缩短后重试")


def validate_article_fields(title: str, digest: str) -> None:
    _validate_title(title)
    if not digest or len(digest) > MAX_DIGEST_CHARS or "\n" in digest or "\r" in digest:
        raise RenderError(f"摘要为空、含换行或超过 {MAX_DIGEST_CHARS} 字")
    if len(AUTHOR) > MAX_AUTHOR_CHARS:
        raise RenderError("作者字段超过长度限制")


def render_article(article: EditedArticle, image_urls: dict[str, str], tail_url: str, *, quick_news: bool = True) -> str:
    parts = [f'<section style="{BODY_STYLE}">']
    blocks, credits = _split_trailing_credits(article.blocks)
    for block in blocks:
        if isinstance(block, TextBlock):
            if not quick_news:
                parts.extend(_render_text_block(block.text))
                continue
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
    if quick_news and (article.editors or article.source or not credits):
        credits.append(EDITOR_LINE + "、".join(article.editors))
        if article.source:
            credits.append("来源：" + article.source)
    if credits:
        footer = "<br />".join(html.escape(line, quote=False) for line in credits)
        parts.append(f'<p style="{EDITOR_STYLE}">{footer}</p>')
    if not tail_url:
        raise RenderError("缺少尾图地址")
    parts.append(
        f'<section style="{TAIL_STYLE}"><img src="{html.escape(tail_url, quote=True)}" style="{IMAGE_STYLE}" /></section>'
    )
    parts.append("</section>")
    return "".join(parts)


def _split_trailing_credits(blocks: tuple[Block, ...]) -> tuple[list[Block], list[str]]:
    body = list(blocks)
    credits: list[str] = []
    for index in range(len(blocks) - 1, -1, -1):
        block = blocks[index]
        if not isinstance(block, TextBlock):
            continue
        lines = block.text.splitlines()
        end = len(lines)
        while end and not lines[end - 1].strip():
            end -= 1
        start = end
        while start:
            previous = start
            while previous and (is_credit(lines[previous - 1]) or _CREDIT_FIELD.match(lines[previous - 1].strip())):
                previous -= 1
            if not any(is_credit(line) for line in lines[previous:start]):
                break
            while previous and not lines[previous - 1].strip():
                previous -= 1
            start = previous
        suffix = [line for line in lines[start:end] if line.strip()]
        if suffix:
            credits[:0] = suffix
            if start:
                body[index] = TextBlock("\n".join(lines[:start]))
            else:
                del body[index]
        if start:
            break
    return body, credits


def _render_text_block(text: str) -> list[str]:
    paragraphs = []
    for paragraph in re.split(r"\n[ \t\u3000]*\n+", text):
        if not paragraph.strip():
            continue
        lines = paragraph.splitlines()
        style = EDITOR_STYLE if all(is_credit(line) for line in lines) else PARAGRAPH_STYLE + "white-space:pre-wrap;"
        content = "<br />".join(html.escape(line, quote=False) for line in lines)
        paragraphs.append(f'<p style="{style}">{content}</p>')
    return paragraphs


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
