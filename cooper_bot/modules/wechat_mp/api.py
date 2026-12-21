"""Small async WeChat Official Account client for images and drafts only."""
from __future__ import annotations

import asyncio
import json
import time

import aiohttp


BASE_URL = "https://api.weixin.qq.com"
_INVALID_TOKEN_CODES = {40001, 40014, 42001}
_MAX_RESPONSE_BYTES = 2 * 1024 * 1024


class WeChatError(RuntimeError):
    def __init__(self, stage: str, code: int | str | None = None):
        self.stage = stage
        self.code = code
        super().__init__(f"{stage}:{code if code is not None else 'error'}")


class WeChatOutcomeUnknown(WeChatError):
    """A draft write may have reached WeChat; callers must not retry it automatically."""


class WeChatDraftAPI:
    """Only stable_token, content-image upload, permanent cover upload and draft/add."""

    def __init__(self, app_id: str, app_secret: str, *, timeout: float = 25.0, base_url: str = BASE_URL):
        if not isinstance(app_id, str) or not app_id.strip() or not isinstance(app_secret, str) or not app_secret.strip():
            raise ValueError("wechat credentials incomplete")
        self.app_id = app_id.strip()
        self._secret = app_secret.strip()
        self.timeout = float(timeout)
        self.base_url = base_url.rstrip("/")
        self._token = ""
        self._token_deadline = 0.0
        self._token_lock = asyncio.Lock()

    async def _request_once(self, method: str, path: str, *, params: dict | None = None,
                            json_body: dict | None = None, form: aiohttp.FormData | None = None,
                            stage: str = "wechat", mutation: bool = False) -> dict:
        timeout = aiohttp.ClientTimeout(total=self.timeout, connect=self.timeout / 2)
        url = self.base_url + path
        response_error = WeChatOutcomeUnknown if mutation else WeChatError
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                kwargs = {"params": params or {}, "allow_redirects": False}
                if json_body is not None:
                    kwargs["data"] = json.dumps(json_body, ensure_ascii=False).encode("utf-8")
                    kwargs["headers"] = {"Content-Type": "application/json; charset=utf-8"}
                elif form is not None:
                    kwargs["data"] = form
                async with session.request(method, url, **kwargs) as response:
                    if response.status != 200:
                        raise response_error(stage, f"http_{response.status}")
                    try:
                        await response.content.readexactly(_MAX_RESPONSE_BYTES + 1)
                    except asyncio.IncompleteReadError as exc:
                        raw = exc.partial
                    else:
                        raise response_error(stage, "response_too_large")
            try:
                payload = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                raise response_error(stage, "invalid_response") from None
            if not isinstance(payload, dict):
                raise response_error(stage, "invalid_response")
            code = payload.get("errcode")
            if code not in (None, 0, "0"):
                try:
                    numeric = int(code)
                except (TypeError, ValueError, OverflowError):
                    raise response_error(stage, "invalid_response") from None
                raise WeChatError(stage, numeric)
            return payload
        except WeChatError:
            raise
        except asyncio.CancelledError:
            raise
        except aiohttp.ClientSSLError as exc:
            raise WeChatError(stage, "tls_error") from exc
        except (aiohttp.ClientConnectorError, aiohttp.ConnectionTimeoutError) as exc:
            raise WeChatError(stage, "connection_error") from exc
        except (aiohttp.ClientError, asyncio.TimeoutError, TimeoutError, OSError) as exc:
            if mutation:
                raise WeChatOutcomeUnknown(stage, "network_result_unknown") from exc
            raise WeChatError(stage, "network_error") from exc

    async def access_token(self, *, force: bool = False) -> str:
        async with self._token_lock:
            now = time.monotonic()
            if not force and self._token and now < self._token_deadline:
                return self._token
            payload = await self._request_once(
                "POST", "/cgi-bin/stable_token", stage="token",
                json_body={"grant_type": "client_credential", "appid": self.app_id, "secret": self._secret},
            )
            token = payload.get("access_token")
            if not isinstance(token, str) or not token:
                raise WeChatError("token", "missing_access_token")
            try:
                expires = max(60, int(payload.get("expires_in") or 7200))
            except (TypeError, ValueError):
                expires = 7200
            self._token = token
            self._token_deadline = now + max(1, expires - 300)
            return token

    async def _authorized(self, stage: str, path: str, *, query: dict | None = None,
                          json_body: dict | None = None, form_factory=None,
                          mutation: bool = False) -> dict:
        for attempt in range(2):
            token = await self.access_token(force=attempt > 0)
            params = dict(query or {})
            params["access_token"] = token
            try:
                return await self._request_once(
                    "POST", path, params=params, json_body=json_body,
                    form=form_factory() if form_factory is not None else None,
                    stage=stage, mutation=mutation,
                )
            except WeChatError as exc:
                if exc.code in _INVALID_TOKEN_CODES:
                    if self._token == token:
                        self._token = ""
                        self._token_deadline = 0.0
                    if attempt == 0 and not mutation:
                        continue
                raise
        raise WeChatError(stage, "authorization_failed")

    async def upload_image(self, data: bytes, filename: str, content_type: str) -> str:
        def form() -> aiohttp.FormData:
            value = aiohttp.FormData()
            value.add_field("media", data, filename=filename, content_type=content_type)
            return value
        payload = await self._authorized(
            "upload_image", "/cgi-bin/media/uploadimg", form_factory=form,
        )
        url = payload.get("url")
        if not isinstance(url, str) or not url.startswith(("http://", "https://")):
            raise WeChatError("upload_image", "missing_url")
        return url

    async def upload_permanent_image(self, data: bytes, filename: str, content_type: str) -> str:
        def form() -> aiohttp.FormData:
            value = aiohttp.FormData()
            value.add_field("media", data, filename=filename, content_type=content_type)
            return value
        payload = await self._authorized(
            "upload_cover", "/cgi-bin/material/add_material", query={"type": "image"}, form_factory=form,
        )
        media_id = payload.get("media_id")
        if not isinstance(media_id, str) or not media_id:
            raise WeChatError("upload_cover", "missing_media_id")
        return media_id

    async def add_draft(self, article: dict) -> str:
        payload = await self._authorized(
            "draft_add", "/cgi-bin/draft/add",
            json_body={"articles": [article]}, mutation=True,
        )
        media_id = payload.get("media_id")
        if not isinstance(media_id, str) or not media_id.strip():
            raise WeChatOutcomeUnknown("draft_add", "missing_media_id")
        return media_id

    async def close(self) -> None:
        return None
