"""Identify publishable text and image blocks in a quoted submission."""
from __future__ import annotations

from dataclasses import replace
import re

from .content import (
    MAX_ARTICLES, QUICK_TAG, ArticleProblem, Extraction, ImageBlock, SourceArticle,
    TextBlock, _Event, parse_articles,
)


_TOPICS = re.compile(r"(?m)^[ \t\u3000]*((?:[#＃][ \t\u3000]*[^#＃\s][^#＃\n]{0,41}[#＃][ \t\u3000]*)+)")
_HEADING = re.compile(r"^【([^】\n]+)】")
_COMMENT = re.compile(r"(?m)^[ \t\u3000]*(?:拟发评论(?:区)?|评论区(?:文案|补充|加一句)?|评论)[ \t]*(?:[：:]|$)")
_CREDIT = re.compile(
    r"^(?:[（(]\s*喻家山下(?:编辑|记者)|"
    r"(?:文|文字|文案|作者|笔者|今日编辑|编辑|责编|摄影|照片|图片|图源|制图|设计|美工|排版|审改|校对|审核|策划|来源|特邀审稿读者|📷)[ \t]*[：:/／])"
)
_REFERENCE = re.compile(r"^(?:参考链接|供审稿(?:参考)?|仅供参考|审稿备注)[：:]")
_LINK = re.compile(r"https?://\S+", re.I)
_SENTENCE_END = re.compile(r"[。！？!?；;]$")


def is_credit(line: str) -> bool:
    return bool(_CREDIT.match(line.strip()))


def _body_text(value: str) -> str:
    normal = value.replace("\r\n", "\n").replace("\r", "\n")
    return _COMMENT.split(normal, maxsplit=1)[0]


def _generic_article(ordinal: int, key: str, events: list[_Event], *, tagged: bool
                     ) -> tuple[SourceArticle | None, ArticleProblem | None]:
    blocks = []
    title = ""
    has_byline = False
    has_explicit_title = False
    unsupported = False
    text_blocks = []
    for event in events:
        if event.kind == "image":
            blocks.append(ImageBlock(event.value))
            continue
        if event.kind != "text":
            unsupported |= event.kind in {"unsupported", "other"}
            continue
        value = str(event.value).strip("\n")
        if not value.strip() or _REFERENCE.match(value.lstrip()):
            continue
        lines = value.splitlines()
        has_byline |= any(is_credit(line) for line in lines)
        if not title:
            for index, line in enumerate(lines):
                first = line.strip()
                if not first or is_credit(first) or _LINK.fullmatch(first):
                    continue
                heading = _HEADING.match(first)
                if heading:
                    title = heading[1].strip()
                    lines[index] = first[heading.end():].lstrip()
                    value = "\n".join(lines).strip("\n")
                    has_explicit_title = bool(title)
                else:
                    title = first
                break
        if value.strip():
            blocks.append(TextBlock(value))
            text_blocks.append(value)

    body_lines = [line.strip() for value in text_blocks for line in value.splitlines()
                  if line.strip() and not is_credit(line) and not _LINK.fullmatch(line.strip())]
    # Without a topic or signature, a separate headline followed by a paragraph is the minimum signal.
    heading_and_body = (
        len(body_lines) >= 2 and 2 <= len(title) <= 32 and not _SENTENCE_END.search(title)
        and any(re.search(r"\n[ \t\u3000]*\n", value) for value in text_blocks)
    )
    has_images = any(isinstance(block, ImageBlock) for block in blocks)
    if not title or not (tagged or has_explicit_title or has_byline or heading_and_body):
        reason = "请给图片稿补一行【标题】后重试" if has_images and not body_lines else "没有找到可确认的稿件，请给原稿加【标题】后重试"
        return None, ArticleProblem(ordinal, "", reason)
    if unsupported:
        return None, ArticleProblem(ordinal, title, "包含暂不支持的附件或卡片，请核对后重试")
    if not body_lines and not has_images:
        return None, ArticleProblem(ordinal, title, "正文为空")
    return SourceArticle(ordinal, title, tuple(blocks), quick_news=False, state_key=key), None


def parse_drafts(events: list[_Event]) -> Extraction:
    """Use the original quick-news parser for quick-news-only submissions."""
    cleaned = [replace(event, value=_body_text(str(event.value))) if event.kind == "text" else event
               for event in events]
    has_quick_news = any(event.kind == "text" and QUICK_TAG.search(event.value) for event in cleaned)
    has_other_topic = any(
        not QUICK_TAG.search(match[1])
        for event in cleaned if event.kind == "text" for match in _TOPICS.finditer(event.value)
    )
    if has_quick_news and not has_other_topic:
        return parse_articles(cleaned)

    # Keep images/credits before the first topic and carry source offsets into the draft state key.
    groups: list[tuple[str, str, list[_Event]]] = [("", "", [])]
    quick_before = 0
    for index, event in enumerate(cleaned):
        entries = groups[-1][2]
        if event.kind != "text":
            entries.append(event)
            continue
        value = str(event.value)
        offset = 0
        for match in _TOPICS.finditer(value):
            if match.start() > offset:
                entries.append(replace(event, value=value[offset:match.start()]))
            topics = match[1].strip()
            label = "quick" if QUICK_TAG.search(topics) else "article"
            key = (str(quick_before + sum(1 for _ in QUICK_TAG.finditer(value[:match.start()])) + 1)
                   if label == "quick" else f"article:{index}:{match.start()}")
            entries = []
            groups.append((label, key, entries))
            offset = match.end()
        if offset < len(value):
            entries.append(replace(event, value=value[offset:]))
        quick_before += sum(1 for _ in QUICK_TAG.finditer(value))

    prefix = groups[0][2]
    if len(groups) == 1:
        parsed, problem = _generic_article(1, "article:0", prefix, tagged=False)
        return Extraction(articles=[parsed] if parsed else [], problems=[problem] if problem else [])
    if len(groups) - 1 > MAX_ARTICLES:
        return Extraction(warnings=[f"本次最多处理 {MAX_ARTICLES} 篇稿件，请拆成多个转发"], limit_exceeded=True)

    extraction = Extraction()
    ambiguous: dict[int, str] = {}
    if groups[1][0] == "article":
        credits = [event for event in prefix if event.kind == "text" and str(event.value).strip()
                   and all(is_credit(line) for line in str(event.value).splitlines() if line.strip())]
        leading_media = [event for event in prefix if event.kind in {"image", "unsupported", "other"}]
        outside_text = any(event.kind == "text" and str(event.value).strip() and event not in credits
                           and not _REFERENCE.match(str(event.value).lstrip()) for event in prefix)
        if leading_media and outside_text:
            ambiguous[1] = "首篇标签前的文字和附件归属不明确，请分开引用核对"
        else:
            groups[1][2][:0] = [event for event in prefix if event in credits or event in leading_media]
    elif any(event.kind == "image" for event in prefix):
        extraction.warnings.append("首篇快讯标签前的图片未写入草稿，请核对归属")

    # A separate image node between two marked pieces can be the previous piece's final
    # image or the next one's opening image. Let the editor resolve it by quoting each piece.
    for index in range(1, len(groups) - 1):
        current, following = groups[index][2], groups[index + 1][2]
        last_text = next((event.node for event in reversed(current)
                          if event.kind == "text" and str(event.value).strip()), None)
        next_text = next((event.node for event in following if event.kind == "text" and str(event.value).strip()), None)
        if current and current[-1].kind in {"image", "unsupported", "other"} and current[-1].node not in {last_text, next_text}:
            reason = "两篇之间的附件归属不明确，请分开引用"
            ambiguous.setdefault(index, reason)
            ambiguous.setdefault(index + 1, reason)

    for ordinal, (label, key, entries) in enumerate(groups[1:], 1):
        if ordinal in ambiguous:
            extraction.problems.append(ArticleProblem(ordinal, "", ambiguous[ordinal]))
            continue
        if label == "quick":
            parsed = parse_articles([_Event("text", "#快讯# "), *entries])
            if len(parsed.articles) == 1 and not parsed.problems:
                extraction.articles.append(replace(parsed.articles[0], ordinal=ordinal, state_key=key))
            else:
                reason = parsed.problems[0].reason if parsed.problems else "快讯的分篇不明确，请分开引用"
                extraction.problems.append(ArticleProblem(ordinal, "", reason))
            continue
        article, problem = _generic_article(ordinal, key, entries, tagged=True)
        if article:
            extraction.articles.append(article)
        if problem:
            extraction.problems.append(problem)
    return extraction
