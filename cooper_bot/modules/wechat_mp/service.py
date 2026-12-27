"""Orchestration for /wechat: quote -> edit -> inline HTML -> WeChat draft."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from dataclasses import dataclass, replace
from pathlib import Path
import time

from cooper_bot.modules.ai.message_context import extract_reply_message_id
from .api import WeChatError, WeChatOutcomeUnknown
from .command import WECHAT_USAGE
from .content import ForwardContentError, SourceArticle, TextBlock, collect_quoted_forward
from .draft_content import parse_drafts
from .editor import TITLE_PREFIX, ArticleEditor, UnsafeEditError
from .media import MediaError, PreparedImage, QQImageReader, prepare_image
from .render import RenderError, draft_article, final_title, render_article, validate_article_fields, validate_content


COVER_FILENAME = "最新消息.jpg"
GENERAL_COVER_FILENAME = "通用封面.jpg"
TAIL_FILENAMES = {"green": "尾图_绿.png", "blue": "尾图_蓝.png", "yellow": "尾图_黄.png"}
UNKNOWN_DRAFT_TEXT = "创建草稿结果未确认，请先到公众号草稿箱核对，不要重复发送本指令。"
_MAX_RETRIES = 20
_RETRY_DELAY_SECONDS = 2


class WeChatDraftConfigurationError(RuntimeError):
    """The feature is enabled but local credentials/assets/state are unusable."""


@dataclass
class _Outcome:
    ordinal: int
    title: str
    ok: bool = False
    existing: bool = False
    media_id: str = ""
    reason: str = ""
    warnings: tuple[str, ...] = ()


def _result_line(item: _Outcome) -> str:
    label = f"{item.ordinal}. 《{item.title}》" if item.title else f"{item.ordinal}. （无标题）"
    if not item.ok:
        return f"{label}：{item.reason or '未生成草稿'}"
    prefix = "此前已生成" if item.existing else "已生成"
    line = f"{label}：{prefix}公众号草稿，草稿ID：{item.media_id}"
    if item.warnings:
        line += "（" + "；".join(item.warnings) + "）"
    return line


class WeChatDraftService:
    def __init__(
        self, log, *, gateway, api, asset_dir, state_path, allowed_group_ids,
        reader: QQImageReader | None = None, editor: ArticleEditor | None = None,
        now=None, retention_days: int = 30, max_state_jobs: int = 500,
    ):
        self.log = log
        self.gateway = gateway
        self.api = api
        self.app_id = str(getattr(api, "app_id", ""))
        self.asset_dir = Path(asset_dir)
        self.state_path = Path(state_path)
        self.allowed_group_ids = frozenset(allowed_group_ids)
        self.reader = reader or QQImageReader()
        self.editor = editor or ArticleEditor(gateway)
        self._now = now or time.time
        self._retention = max(1, int(retention_days)) * 86400
        self._max_state_jobs = max(10, int(max_state_jobs))
        self._state = {"version": 1, "jobs": {}, "covers": {}}
        self._state_lock = asyncio.Lock()
        self._cover_lock = asyncio.Lock()
        self._image_slots = asyncio.Semaphore(2)
        self._active: set[tuple[str, str]] = set()
        self._tasks: set[asyncio.Task] = set()
        self._asset_cache: dict[str, tuple[str, object]] = {}
        self._load_state()

    # ---------- persistence ----------

    def _load_state(self) -> None:
        try:
            raw = json.loads(self.state_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict) and isinstance(raw.get("jobs"), dict) and isinstance(raw.get("covers"), dict):
                self._state = {"version": 1, "jobs": raw["jobs"], "covers": raw["covers"]}
        except FileNotFoundError:
            pass
        except (OSError, ValueError) as exc:
            self.log.warning(f"公众号草稿状态读取失败，使用空状态 ({type(exc).__name__})")
        self._prune_state()

    def _prune_state(self) -> None:
        cutoff = float(self._now()) - self._retention
        jobs = self._state.get("jobs", {})
        expired = [key for key, value in jobs.items()
                   if not isinstance(value, dict) or float(value.get("updated_at") or 0) < cutoff]
        for key in expired:
            jobs.pop(key, None)
        if len(jobs) > self._max_state_jobs:
            oldest = sorted(jobs, key=lambda key: float((jobs.get(key) or {}).get("updated_at") or 0))
            for key in oldest[:len(jobs) - self._max_state_jobs]:
                jobs.pop(key, None)

    def _save_state_sync(self) -> None:
        self._prune_state()
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        temp = self.state_path.with_name(self.state_path.name + ".tmp")
        temp.write_text(json.dumps(self._state, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        os.replace(temp, self.state_path)

    async def _job_snapshot(self, job_key: str) -> dict:
        async with self._state_lock:
            job = self._state.get("jobs", {}).get(job_key)
            return json.loads(json.dumps(job or {}))

    async def _set_article_status(self, job_key: str, article_key: str, status: str, *, media_id: str = "") -> None:
        async with self._state_lock:
            now = float(self._now())
            job = self._state.setdefault("jobs", {}).setdefault(job_key, {"articles": {}, "updated_at": now})
            entry = job.setdefault("articles", {}).setdefault(article_key, {})
            entry["status"] = status
            if media_id:
                entry["media_id"] = media_id
            job["updated_at"] = now
            self._save_state_sync()

    async def _cached_cover(self, cache_key: str) -> str:
        async with self._state_lock:
            value = self._state.get("covers", {}).get(cache_key)
        return value if isinstance(value, str) else ""

    async def _store_cover(self, cache_key: str, media_id: str) -> None:
        async with self._state_lock:
            self._state.setdefault("covers", {})[cache_key] = media_id
            self._save_state_sync()

    async def _forget_cover(self, cache_key: str) -> None:
        async with self._state_lock:
            self._state.setdefault("covers", {}).pop(cache_key, None)
            self._save_state_sync()

    # ---------- command and jobs ----------

    async def handle_command(self, api, ctx, evt: dict, rest: str, *, reply, logsvc) -> None:
        if int(getattr(ctx, "level", 0) or 0) < 2:
            await reply(api, ctx, "权限不足：/wechat 需要至少 2 级权限。", logsvc)
            return
        if ctx.scene == "group" and ctx.group_id not in self.allowed_group_ids:
            await reply(api, ctx, "本群未开启审稿功能，不能使用 /wechat。", logsvc)
            return
        if rest:
            await reply(api, ctx, WECHAT_USAGE, logsvc)
            return
        quoted_id = extract_reply_message_id(evt)
        if not quoted_id:
            await reply(api, ctx, WECHAT_USAGE, logsvc)
            return
        active_key = (self.app_id, str(quoted_id))
        if active_key in self._active:
            await reply(api, ctx, "该稿件正在排版处理中，请稍候。", logsvc)
            return
        self._active.add(active_key)
        task = asyncio.create_task(self._run_job(api, ctx, evt, str(quoted_id), reply, logsvc, active_key))
        self._tasks.add(task)
        task.add_done_callback(self._job_done)
        await reply(api, ctx, "已收到，正在排版公众号稿件。", logsvc)

    def _job_done(self, task: asyncio.Task) -> None:
        self._tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self.log.warning(f"公众号草稿任务异常 ({type(exc).__name__})")

    async def wait_idle(self) -> None:
        while self._tasks:
            await asyncio.gather(*tuple(self._tasks), return_exceptions=True)

    async def close(self) -> None:
        tasks = tuple(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()
        close = getattr(self.api, "close", None)
        if callable(close):
            result = close()
            if asyncio.iscoroutine(result):
                await result

    async def _say(self, reply, api, ctx, logsvc, text: str) -> None:
        try:
            await reply(api, ctx, text, logsvc)
        except Exception as exc:
            self.log.warning(f"公众号草稿回执发送失败 ({type(exc).__name__})")

    def _format_result(self, lines: list[str], extraction_warnings: list[str]) -> str:
        if not lines and not extraction_warnings:
            return "没有找到可生成的公众号稿件。"
        return "\n".join([*lines, *extraction_warnings]).strip()

    async def _run_job(self, api, ctx, evt: dict, quoted_id: str, reply, logsvc, active_key) -> None:
        try:
            try:
                events, _, _ = await collect_quoted_forward(api, quoted_id, command_event=evt)
                extraction = parse_drafts(events)
            except Exception as exc:
                message = str(exc) if isinstance(exc, ForwardContentError) else "读取引用的稿件失败，请稍后重试。"
                await self._say(reply, api, ctx, logsvc, message)
                return
            if not extraction.articles and not extraction.problems:
                await self._say(reply, api, ctx, logsvc, self._format_result([], extraction.warnings))
                return
            if extraction.limit_exceeded:
                await self._say(reply, api, ctx, logsvc, extraction.warnings[-1])
                return
            job_key = hashlib.sha256(f"{self.app_id}\n{quoted_id}".encode("utf-8")).hexdigest()
            state = await self._job_snapshot(job_key)
            statuses = state.get("articles", {}) if isinstance(state.get("articles"), dict) else {}
            outcomes: list[_Outcome] = []
            for problem in extraction.problems:
                outcomes.append(_Outcome(problem.ordinal, problem.title, reason=problem.reason))
            for article in extraction.articles:
                article_key = article.state_key or str(article.ordinal)
                previous = statuses.get(article_key, {})
                status = previous.get("status") if isinstance(previous, dict) else None
                if status == "done" and isinstance(previous.get("media_id"), str):
                    outcomes.append(_Outcome(article.ordinal, article.title, ok=True, existing=True,
                                             media_id=previous["media_id"]))
                    continue
                if status in ("creating", "unknown"):
                    outcomes.append(_Outcome(article.ordinal, article.title, reason=UNKNOWN_DRAFT_TEXT))
                    continue
                outcome = await self._process_article(api, article, job_key, article_key)
                outcomes.append(outcome)
                if outcome.ok:
                    await self._say(reply, api, ctx, logsvc, _result_line(outcome))
            outcomes.sort(key=lambda item: item.ordinal)
            lines = [_result_line(item) for item in outcomes if not item.ok or item.existing]
            if lines or extraction.warnings or not outcomes:
                await self._say(reply, api, ctx, logsvc, self._format_result(lines, extraction.warnings))
            self.log.info(f"公众号草稿处理结束：成功 {sum(1 for x in outcomes if x.ok)}，未成功 {sum(1 for x in outcomes if not x.ok)}")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.log.warning(f"公众号草稿处理失败 ({type(exc).__name__})")
            await self._say(reply, api, ctx, logsvc, "公众号稿件处理失败，请稍后重试。")
        finally:
            self._active.discard(active_key)

    # ---------- article pipeline ----------

    async def _asset(self, filename: str):
        path = (self.asset_dir / filename).resolve()
        try:
            path.relative_to(self.asset_dir.resolve())
        except ValueError:
            raise MediaError("公众号素材路径不允许") from None
        cached = self._asset_cache.get(filename)
        try:
            stat = path.stat()
        except OSError:
            raise MediaError(f"缺少素材 {filename}") from None
        if cached is not None and cached[0] == f"{stat.st_mtime_ns}:{stat.st_size}":
            return cached[1]
        if not path.is_file():
            raise MediaError(f"缺少素材 {filename}")
        raw = path.read_bytes()
        prepared = await asyncio.to_thread(prepare_image, raw, filename)
        self._asset_cache[filename] = (f"{stat.st_mtime_ns}:{stat.st_size}", prepared)
        return prepared

    async def _cover_media_id(self, filename: str) -> tuple[str, str]:
        prepared = await self._asset(filename)
        cache_key = f"{self.app_id}:{hashlib.sha256(prepared.data).hexdigest()}"
        async with self._cover_lock:
            existing = await self._cached_cover(cache_key)
            if existing:
                return existing, cache_key
            media_id = await self._upload_image(self.api.upload_permanent_image, prepared)
            await self._store_cover(cache_key, media_id)
            return media_id, cache_key

    async def _upload_image(self, upload, image: PreparedImage) -> str:
        for attempt in range(_MAX_RETRIES + 1):
            try:
                return await upload(image.data, image.filename, image.content_type)
            except WeChatError as exc:
                if attempt == _MAX_RETRIES or not _temporary_wechat_error(exc):
                    raise
                await asyncio.sleep(_RETRY_DELAY_SECONDS)

    async def _process_article(self, api, article: SourceArticle, job_key: str, article_key: str) -> _Outcome:
        outcome = _Outcome(article.ordinal, article.title)
        try:
            try:
                edited = await asyncio.to_thread(self.editor.edit, article)
            except UnsafeEditError:
                outcome.reason = "润色建议会改变数字、链接或引语，已拒绝本篇"
                return outcome
            outcome.warnings = edited.warnings
            title = final_title(edited.title, quick_news=article.quick_news)
            validate_article_fields(title, edited.digest)
            original_title = edited.title.strip()
            if title != (TITLE_PREFIX if article.quick_news else "") + original_title:
                if not any(isinstance(block, TextBlock) and original_title in block.text for block in edited.blocks):
                    edited = replace(edited, blocks=(TextBlock(original_title), *edited.blocks))
                outcome.warnings += ("标题已缩短，原标题保留在正文",)

            cover_filename = COVER_FILENAME
            if not article.quick_news and (self.asset_dir / GENERAL_COVER_FILENAME).is_file():
                cover_filename = GENERAL_COVER_FILENAME
            prepared_images = {}
            for index, image in enumerate(article.images, 1):
                try:
                    async with self._image_slots:
                        raw = await self.reader.read(api, image)
                        prepared_images[image.ref] = await asyncio.to_thread(
                            prepare_image, raw, image.name or "image", attachment=bool(image.attachment_scope),
                        )
                except MediaError as exc:
                    raise MediaError(f"第 {index} 张配图：{exc}") from exc

            cover_id = cover_key = ""
            for draft_attempt in range(2):
                try:
                    cover_id, cover_key = await self._cover_media_id(cover_filename)
                    image_urls: dict[str, str] = {}
                    uploaded: dict[str, str] = {}
                    for ref, prepared in prepared_images.items():
                        digest = hashlib.sha256(prepared.data).hexdigest()
                        url = uploaded.get(digest)
                        if url is None:
                            url = await self._upload_image(self.api.upload_image, prepared)
                            uploaded[digest] = url
                        image_urls[ref] = url
                    tail_name = TAIL_FILENAMES[edited.tail_theme]
                    tail = await self._asset(tail_name)
                    tail_url = await self._upload_image(self.api.upload_image, tail)
                    content = render_article(edited, image_urls, tail_url, quick_news=article.quick_news)
                    validate_content(content)
                    payload = draft_article(title, edited.digest, content, cover_id)
                    break
                except WeChatError as exc:
                    if draft_attempt == 0 and exc.code == 40007 and cover_key:
                        await self._forget_cover(cover_key)
                        continue
                    raise _ArticleFailure(_wechat_error_message(exc)) from exc
            else:
                outcome.reason = "草稿创建失败"
                return outcome

            cover_refreshed = False
            for draft_attempt in range(_MAX_RETRIES + 1):
                await self._set_article_status(job_key, article_key, "creating")
                try:
                    media_id = await self.api.add_draft(payload)
                except asyncio.CancelledError:
                    raise
                except WeChatOutcomeUnknown:
                    await self._set_article_status(job_key, article_key, "unknown")
                    outcome.reason = UNKNOWN_DRAFT_TEXT
                    return outcome
                except WeChatError as exc:
                    await self._set_article_status(job_key, article_key, "failed")
                    rejected = exc.stage == "draft_add" and isinstance(exc.code, int)
                    if draft_attempt == _MAX_RETRIES or not (rejected or _temporary_wechat_error(exc)):
                        outcome.reason = _wechat_error_message(exc)
                        return outcome
                    await asyncio.sleep(_RETRY_DELAY_SECONDS)
                    if rejected and exc.code == 40007 and cover_key and not cover_refreshed:
                        await self._forget_cover(cover_key)
                        cover_id, cover_key = await self._cover_media_id(cover_filename)
                        payload["thumb_media_id"] = cover_id
                        cover_refreshed = True
                    continue
                try:
                    await self._set_article_status(job_key, article_key, "done", media_id=media_id)
                except OSError as exc:
                    self.log.warning(f"公众号草稿 ID 保存失败 ({type(exc).__name__})")
                outcome.ok = True
                outcome.media_id = media_id
                return outcome
            outcome.reason = "草稿创建失败"
            return outcome
        except WeChatError as exc:
            outcome.reason = _wechat_error_message(exc)
        except (MediaError, RenderError, _ArticleFailure) as exc:
            outcome.reason = str(exc) or "内容处理失败"
        except Exception as exc:
            self.log.warning(f"公众号草稿单篇处理失败 ({type(exc).__name__})")
            outcome.reason = "内容处理失败，请稍后重试"
        return outcome


class _ArticleFailure(RuntimeError):
    pass


def _temporary_wechat_error(error: WeChatError) -> bool:
    return error.code in (-1, 40164, "connection_error") or (
        error.stage == "token" and error.code == "network_error"
    )


def _wechat_error_message(error: WeChatError) -> str:
    stage = getattr(error, "stage", "")
    code = getattr(error, "code", None)
    if stage == "token":
        return "公众号凭据无效或获取接口凭据失败，请检查 AppID、AppSecret 和 IP 白名单"
    if stage in ("upload_image", "upload_cover"):
        return "公众号图片上传失败，请稍后重试"
    if stage == "draft_add":
        if code in ("connection_error", "tls_error"):
            return "连接公众号草稿接口失败，请稍后重试"
        return f"公众号草稿接口拒绝创建（错误码 {code}）"
    return "公众号接口调用失败"
