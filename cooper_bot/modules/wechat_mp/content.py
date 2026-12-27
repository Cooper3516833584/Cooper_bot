"""Read quoted submissions and split tagged quick-news items without rewriting them."""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import re

from cooper_bot.modules.ai.message_context import message_id, message_segments, request_message_id, session_key_from_onebot_event
from cooper_bot.modules.ai.quote_context import _verified_event


MAX_DEPTH = 5
MAX_NODES = 150
MAX_REMOTE_CALLS = 8
MAX_TEXT = 48000
MAX_IMAGES = 30
MAX_ARTICLES = 24
QUICK_TAG = re.compile(r"[#＃][ \t\u3000]*快讯[ \t\u3000]*[#＃]")
_BYLINE = re.compile(r"^(?:[（(]\s*喻家山下编辑|今日编辑[：:])")
_BODY_TITLE_BREAK = re.compile(r"[，。！？；,!?;]")
_UNSUPPORTED = {"video", "record", "file"}


class ForwardContentError(RuntimeError):
    """A quoted message could not be read reliably as a merged forward."""


@dataclass(frozen=True)
class ImageRef:
    ref: str
    url: str = ""
    file: str = ""
    file_id: str = ""
    path: str = ""
    name: str = ""
    attachment_scope: str = ""
    file_size: str = ""

    def fingerprint(self) -> str:
        """Stable-enough source identity for a forwarded image."""
        return self.file_id or self.file or self.name or self.path or self.ref


@dataclass(frozen=True)
class TextBlock:
    text: str


@dataclass(frozen=True)
class ImageBlock:
    image: ImageRef


Block = TextBlock | ImageBlock


@dataclass(frozen=True)
class SourceArticle:
    ordinal: int
    title: str
    blocks: tuple[Block, ...]
    quick_news: bool = True
    state_key: str = ""

    @property
    def plain_text(self) -> str:
        return "\n".join(block.text for block in self.blocks if isinstance(block, TextBlock))

    @property
    def images(self) -> tuple[ImageRef, ...]:
        return tuple(block.image for block in self.blocks if isinstance(block, ImageBlock))


@dataclass(frozen=True)
class ArticleProblem:
    ordinal: int
    title: str
    reason: str


@dataclass
class Extraction:
    articles: list[SourceArticle] = field(default_factory=list)
    problems: list[ArticleProblem] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    fingerprint: str = ""
    limit_exceeded: bool = False


@dataclass
class _Event:
    kind: str
    value: object
    node: int = 0


@dataclass
class _Collector:
    events: list[_Event] = field(default_factory=list)
    nodes: int = 0
    remote_calls: int = 0
    text_chars: int = 0
    images: int = 0
    complete: bool = True
    saw_forward: bool = False
    attachment_scope: str = ""

    def add_text(self, text: str, node: int) -> None:
        if not text:
            return
        if self.text_chars + len(text) > MAX_TEXT:
            self.complete = False
            return
        self.text_chars += len(text)
        self.events.append(_Event("text", text, node))

    def add_image(self, data: dict, node: int, *, attachment: bool = False) -> None:
        if self.images >= MAX_IMAGES:
            self.complete = False
            return
        self.images += 1
        self.events.append(_Event("image", ImageRef(
            ref=str(self.images),
            url=str(data.get("url") or ""),
            file=str(data.get("file") or ""),
            file_id=str(data.get("file_id") or data.get("file_unique") or ""),
            path=str(data.get("path") or ""),
            name=str(data.get("name") or data.get("file_name") or (data.get("file") if attachment else "") or ""),
            attachment_scope=self.attachment_scope if attachment else "",
            file_size=str(data.get("file_size") or "") if attachment else "",
        ), node))


def _response_data(response: object) -> object | None:
    if not isinstance(response, dict):
        return None
    if response.get("status") != "ok" or response.get("retcode") != 0:
        return None
    return response.get("data")


def _source_segments(source: dict) -> list[dict]:
    message = source.get("content")
    if message is None:
        message = source.get("message")
    if isinstance(message, list):
        return message
    return message_segments(message, source.get("raw_message", ""))


async def _expand_segments(api, segments: list[dict], *, depth: int, ancestors: frozenset[str],
                           collector: _Collector, node_number: int = 0) -> None:
    for segment in segments:
        if not isinstance(segment, dict):
            continue
        kind = str(segment.get("type") or "").lower()
        data = segment.get("data") if isinstance(segment.get("data"), dict) else {}
        if kind == "text":
            collector.add_text(str(data.get("text") or ""), node_number)
            continue
        if kind == "image":
            collector.add_image(data, node_number)
            continue
        if kind == "file" and collector.attachment_scope and data.get("file_id"):
            name = str(data.get("name") or data.get("file_name") or data.get("file") or "")
            if name.lower().endswith((".jpg", ".jpeg", ".png")):
                collector.add_image(data, node_number, attachment=True)
                continue
        if kind in _UNSUPPORTED:
            collector.events.append(_Event("unsupported", kind, node_number))
            continue
        if kind in {"json", "xml"}:
            collector.events.append(_Event("other", kind, node_number))
            continue
        if kind != "forward":
            continue
        collector.saw_forward = True
        fid = str(data.get("id") or data.get("message_id") or "")
        if depth >= MAX_DEPTH or (fid and fid in ancestors):
            collector.complete = False
            continue
        nodes = data.get("content")
        if not isinstance(nodes, list) or not nodes:
            if not fid or collector.remote_calls >= MAX_REMOTE_CALLS:
                collector.complete = False
                continue
            collector.remote_calls += 1
            response = await api.call("get_forward_msg", {"message_id": fid}, timeout=6)
            payload = _response_data(response)
            nodes = payload.get("messages") if isinstance(payload, dict) else payload
        if not isinstance(nodes, list) or not nodes:
            collector.complete = False
            continue
        for node in nodes:
            if collector.nodes >= MAX_NODES:
                collector.complete = False
                break
            collector.nodes += 1
            if not isinstance(node, dict):
                collector.complete = False
                continue
            inner = node.get("data") if str(node.get("type") or "").lower() == "node" else node
            if not isinstance(inner, dict) or not any(key in inner for key in ("content", "message", "raw_message")):
                collector.complete = False
                continue
            await _expand_segments(
                api, _source_segments(inner), depth=depth + 1,
                ancestors=ancestors | ({fid} if fid else set()), collector=collector, node_number=collector.nodes,
            )
            if not collector.complete:
                return


async def collect_quoted_forward(api, quoted_id: str | int, *, command_event: dict | None = None
                                 ) -> tuple[list[_Event], bool, str]:
    """Read a quoted message or all nodes in its merged forward in order."""
    lookup_id = request_message_id(quoted_id) or quoted_id
    response = await api.call("get_msg", {"message_id": lookup_id}, timeout=10)
    data = _response_data(response)
    if not isinstance(data, dict):
        raise ForwardContentError("无法读取被引用的消息")
    scope = ""
    if command_event is not None:
        scope = session_key_from_onebot_event(command_event)
        if (not scope or message_id(data.get("message_id")) != message_id(quoted_id)
                or _verified_event(data, command_event, scope, str(quoted_id)) is None):
            raise ForwardContentError("只能排版当前会话中可核验的引用消息")
    segments = message_segments(data.get("message"), data.get("raw_message", ""))
    collector = _Collector(attachment_scope=scope)
    forwards = [segment for segment in segments if isinstance(segment, dict)
                and str(segment.get("type") or "").lower() == "forward"]
    await _expand_segments(api, forwards or segments, depth=0, ancestors=frozenset(), collector=collector)
    if not collector.complete:
        raise ForwardContentError("引用内容读取不完整或超出处理上限")
    if command_event is None and not forwards and not any(
        event.kind == "text" and QUICK_TAG.search(event.value) for event in collector.events
    ):
        raise ForwardContentError("请引用带 #快讯# 的消息或合并转发")
    identity = []
    for event in collector.events:
        if event.kind == "text":
            identity.append(["text", str(event.value)])
        elif event.kind == "image":
            identity.append(["image", event.value.fingerprint()])
        else:
            identity.append([event.kind, str(event.value)])
    fingerprint = hashlib.sha256(
        json.dumps(identity, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return collector.events, True, fingerprint


@dataclass
class _ArticleBuilder:
    ordinal: int
    entries: list[tuple[str, object]] = field(default_factory=list)
    unsupported: list[str] = field(default_factory=list)

    def add_text(self, text: str) -> None:
        if text:
            self.entries.append(("text", text))

    def add_image(self, image: ImageRef) -> None:
        self.entries.append(("image", image))

    def finish(self) -> tuple[SourceArticle | None, ArticleProblem | None]:
        title = ""
        for index, (kind, value) in enumerate(self.entries):
            if kind == "text" and str(value).strip():
                raw = str(value).replace("\r\n", "\n").replace("\r", "\n").lstrip()
                if raw.startswith("【"):
                    close = raw.find("】", 1)
                    if close > 1:
                        title = raw[1:close].strip()
                        remainder = raw[close + 1:]
                    else:
                        return None, ArticleProblem(self.ordinal, "", "标题格式不完整")
                else:
                    first, _, remainder = raw.partition("\n")
                    title = first.strip()
                    ending = title.rstrip("”’」』）】\"'")
                    following = [remainder, *(str(entry) for kind, entry in self.entries[index + 1:] if kind == "text")]
                    if ending.endswith("。") or (
                        ending.endswith(("！", "？", "!", "?"))
                        and not any(
                            line.strip() and not _BYLINE.match(line.strip())
                            for text in following for line in text.splitlines()
                        )
                    ):
                        title = _BODY_TITLE_BREAK.split(title, maxsplit=1)[0].strip() or title
                        remainder = raw
                self.entries[index] = ("text", remainder)
                break
        if not title:
            return None, ArticleProblem(self.ordinal, "", "缺少可识别的标题")
        if self.unsupported:
            return None, ArticleProblem(self.ordinal, title, "包含暂不支持的视频、语音或文件，请修改后重试")
        blocks: list[Block] = []
        for kind, value in self.entries:
            if kind == "image":
                blocks.append(ImageBlock(value))
                continue
            lines = str(value).replace("\r\n", "\n").replace("\r", "\n").split("\n")
            for line in lines:
                paragraph = line.strip()
                if paragraph:
                    blocks.append(TextBlock(paragraph))
        if not any(isinstance(block, TextBlock) for block in blocks):
            return None, ArticleProblem(self.ordinal, title, "正文为空")
        return SourceArticle(self.ordinal, title, tuple(blocks)), None


def parse_articles(events: list[_Event]) -> Extraction:
    """Each quick-news tag starts one article; all following text/images belong to it."""
    builders: list[_ArticleBuilder] = []
    current: _ArticleBuilder | None = None
    orphan_images = 0
    limit_exceeded = False
    for event in events:
        if limit_exceeded:
            break
        if event.kind == "text":
            value = str(event.value)
            position = 0
            for match in QUICK_TAG.finditer(value):
                if current is not None:
                    current.add_text(value[position:match.start()])
                current = _ArticleBuilder(len(builders) + 1)
                if len(builders) >= MAX_ARTICLES:
                    limit_exceeded = True
                    current = None
                    break
                builders.append(current)
                position = match.end()
            if current is not None and position < len(value):
                current.add_text(value[position:])
        elif event.kind == "image":
            if current is not None:
                current.add_image(event.value)
            else:
                orphan_images += 1
        elif event.kind == "unsupported":
            if current is not None and str(event.value) not in current.unsupported:
                current.unsupported.append(str(event.value))
    extraction = Extraction(limit_exceeded=limit_exceeded)
    if limit_exceeded:
        extraction.warnings.append(f"本次最多处理 {MAX_ARTICLES} 条快讯，后续内容未处理")
    if orphan_images:
        extraction.warnings.append(f"有 {orphan_images} 张图片不在任何快讯范围内，未写入草稿")
    for builder in builders:
        article, problem = builder.finish()
        if article is not None:
            extraction.articles.append(article)
        elif problem is not None:
            extraction.problems.append(problem)
    return extraction
