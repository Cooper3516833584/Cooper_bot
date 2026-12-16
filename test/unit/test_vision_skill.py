from __future__ import annotations

import asyncio
import base64
import io
import json
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional
from unittest.mock import AsyncMock, Mock
from urllib.parse import parse_qs, urlsplit

import pytest
from PIL import Image

from cooper_bot.core import config
from cooper_bot.modules.vision.vision_skill import (
    VisionResolution,
    VisionSkill,
    VisionSlot,
    VisualSegment,
    _QQGroupImageURLExpired,
    _VisionDownloadError,
    build_source_key,
)


class _DummyLog:
    def __init__(self) -> None:
        self.records: list[str] = []

    def info(self, msg: str) -> None:
        self.records.append(str(msg))

    def warning(self, msg: str) -> None:
        self.records.append(str(msg))


def _fake_png_bytes() -> bytes:
    import base64

    return base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
    )


def _distinct_png_downloader() -> "Any":
    import hashlib as _hashlib

    def _dl(url: str) -> bytes:
        seed = int(_hashlib.md5(str(url).encode("utf-8")).hexdigest()[:4], 16) % 255
        buf = io.BytesIO()
        Image.new("RGB", (8, 8), (seed, 20, 200 - seed)).save(buf, format="PNG")
        return buf.getvalue()

    return _dl


class _FakeCompletions:
    def __init__(self, content: str) -> None:
        self._content = content
        self.calls: list[dict[str, Any]] = []
        self.active = 0
        self.peak = 0

    async def create(self, **kwargs) -> Any:
        self.calls.append(kwargs)
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            await asyncio.sleep(0.02)
            return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=self._content))])
        finally:
            self.active -= 1


class _FakeClient:
    def __init__(self, content: str = '{"kind":"表情包","scene":"一只猫","visible_text":"","emotion":"","intent":""}') -> None:
        self.chat = SimpleNamespace(completions=_FakeCompletions(content))


class _FakeAPI:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    async def call(self, action: str, params: dict, timeout: float = 8.0) -> Optional[dict]:
        self.calls.append((action, params))
        return None

    async def get_file(self, file_id: str, timeout: float = 180.0, retries: int = 2, retry_delay: float = 2.0) -> Optional[dict]:
        self.calls.append(("get_file", {"file_id": file_id}))
        return None


def _make_skill(
    log=None,
    *,
    content: str = '{"kind":"表情包","scene":"一只猫","visible_text":"","emotion":"","intent":""}',
    downloader=None,
    clock=None,
    max_concurrency: int = 4,
) -> VisionSkill:
    svc = VisionSkill(
        log=log or _DummyLog(),
        client=_FakeClient(content),
        downloader=downloader or (lambda url: _fake_png_bytes()),
        clock=clock or (lambda: 1000.0),
    )
    svc.cache_ttl = 600.0
    svc.max_concurrency = max_concurrency
    return svc


def _image_slot(slot_id: str, *, url: str = "", file_id: str = "", segment_type: str = "image", **kw) -> VisionSlot:
    data: dict[str, Any] = dict(slot_id=slot_id, index=1, segment_type=segment_type, url=url, file_id=file_id)
    data.update(kw)
    return VisionSlot(**data)


async def test_ocr_and_json_review_use_same_prepared_image(monkeypatch) -> None:
    from cooper_bot.modules.vision import signin_ocr

    ocr_inputs = []

    def scan(image_bytes):
        ocr_inputs.append(image_bytes)
        return [(None, "图书馆通知", 0.96)], None

    monkeypatch.setattr(signin_ocr, "_get_rapid_ocr", lambda: scan)
    svc = _make_skill(content='```json\n{"suggest":true,"editorial_score":2}\n```')
    text, data_url = await svc.ocr_image(_FakeAPI(), _image_slot("1:1", url="https://a/1.png"))
    calls = svc._client.chat.completions.calls
    assert text == "图书馆通知" and not calls
    assert ocr_inputs == [base64.b64decode(data_url.split(",", 1)[1])]
    assert await svc.ask_image_json(data_url, "群聊上下文", max_tokens=500) == {"suggest": True, "editorial_score": 2}
    [text_part, image_part] = calls[0]["messages"][0]["content"]
    assert text_part["text"] == "群聊上下文" and image_part["image_url"]["url"] == data_url


def _mock_image_http(monkeypatch, error_code, png=None):
    from cooper_bot.modules.vision import vision_skill

    body = json.dumps({"retcode": error_code, "retmsg": "url has expired"}).encode()
    error = AsyncMock()
    error.__aenter__.return_value = error
    error.status = 400
    error.content = SimpleNamespace(
        readexactly=AsyncMock(side_effect=asyncio.IncompleteReadError(body, 2048)),
    )
    session = AsyncMock()
    session.__aenter__.return_value = session
    responses = [error]
    if png is not None:
        async def chunks(_size):
            yield png

        ok = AsyncMock()
        ok.__aenter__.return_value = ok
        ok.status = 200
        ok.content_length = len(png)
        ok.content = SimpleNamespace(iter_chunked=chunks)
        responses.append(ok)
    session.get = Mock(side_effect=responses)
    monkeypatch.setattr(
        vision_skill, "aiohttp",
        SimpleNamespace(ClientSession=Mock(return_value=session), ClientTimeout=Mock()),
    )
    return session.get


def _rkey_response(group_key):
    return {"status": "ok", "retcode": 0, "data": [
        {"type": "private", "rkey": "private-key"},
        {"type": "group", "rkey": group_key},
    ]}


async def test_manuscript_image_retries_qq_expiry_with_current_group_key(monkeypatch):
    source = "https://gchat.qpic.cn/download?appid=1407&fileid=file%2Bid&spec=0&rkey=expired"
    get = _mock_image_http(monkeypatch, -5503007, _fake_png_bytes())
    svc = _make_skill(content='{"observation":"测试图片"}')
    svc._downloader = None
    api = SimpleNamespace(call=AsyncMock(return_value=_rkey_response("&rkey=current%2Bkey")))

    seen = await svc.inspect_image_json(api, _image_slot("15:1", url=source, file="qq-token"), "检查图片", max_tokens=450)

    assert seen == {"observation": "测试图片"}
    api.call.assert_awaited_once_with("get_rkey", {}, timeout=5)
    assert get.call_args_list[0].args == (source,)
    refreshed = urlsplit(get.call_args_list[1].args[0])
    assert refreshed.hostname == "gchat.qpic.cn" and refreshed.path == "/download"
    assert parse_qs(refreshed.query) == {
        "appid": ["1407"], "fileid": ["file+id"], "spec": ["0"], "rkey": ["current+key"],
    }


@pytest.mark.parametrize("host, error_code", [
    ("gchat.qpic.cn", -1),
    ("gchat.qpic.cn@untrusted.invalid", -5503007),
])
async def test_other_download_errors_do_not_request_group_key(monkeypatch, host, error_code):
    get = _mock_image_http(monkeypatch, error_code)
    svc = _make_skill()
    svc._downloader = None
    api = SimpleNamespace(call=AsyncMock())
    source = f"https://{host}/download?appid=1407&fileid=file&rkey=expired"

    with pytest.raises(_VisionDownloadError, match="http 400"):
        await svc._prepare_image(api, _image_slot("15:1", url=source))

    get.assert_called_once()
    api.call.assert_not_awaited()


async def test_cdn_expiry_keeps_existing_fallback_after_one_key_refresh():
    source = "https://gchat.qpic.cn/download?appid=1407&fileid=file&rkey=expired"
    fallback = "https://example.invalid/cache.png"
    download = Mock(side_effect=[
        _QQGroupImageURLExpired("expired"),
        _QQGroupImageURLExpired("still expired"),
        _fake_png_bytes(),
    ])
    svc = _make_skill(downloader=download)
    api = SimpleNamespace(call=AsyncMock(side_effect=[
        _rkey_response("current"),
        {"status": "ok", "retcode": 0, "data": {"url": fallback}},
    ]))

    _, data = await svc._prepare_image(api, _image_slot("15:1", url=source, file="qq-token"))

    assert data
    assert [call.args[0] for call in api.call.await_args_list] == ["get_rkey", "get_image"]
    assert download.call_args_list[-1].args == (fallback,)


@pytest.mark.parametrize("cache_type", ["Pic", "Emoji", "temp"])
async def test_expired_qq_image_uses_napcat_cache_for_ocr(monkeypatch, tmp_path, cache_type) -> None:
    from cooper_bot.modules.vision import signin_ocr

    monkeypatch.setattr(config, "NAPCAT_DIR", tmp_path)
    monkeypatch.setattr(config, "NAPCAT_TEMP_HOST_DIR", tmp_path / "napcat-temp")
    if cache_type == "temp":
        container_path = config.NAPCAT_TEMP_CONTAINER_DIR + "/image.png"
        cache_file = config.NAPCAT_TEMP_HOST_DIR / "image.png"
    else:
        relative = f"account/nt_data/{cache_type}/2026-12/Ori/image.png"
        container_path = "/app/.config/QQ/" + relative
        cache_file = tmp_path / "qq" / relative
    cache_file.parent.mkdir(parents=True)
    cache_file.write_bytes(_fake_png_bytes())
    url = "https://gchat.qpic.cn/download?sample=expired"
    download = Mock(side_effect=_VisionDownloadError("http 400"))
    svc = _make_skill(downloader=download)
    api = SimpleNamespace(call=AsyncMock(return_value={
        "status": "ok", "retcode": 0, "data": {"url": url, "file": container_path},
    }))
    scan = Mock(return_value="图书馆通知")
    monkeypatch.setattr(signin_ocr, "recognize_image_text", scan)

    text, data_url = await svc.ocr_image(api, _image_slot("1:1", url=url, file="file-token"))

    assert text == "图书馆通知"
    scan.assert_called_once_with(base64.b64decode(data_url.split(",", 1)[1]))
    download.assert_called_once_with(url)
    api.call.assert_awaited_once_with("get_image", {"file": "file-token"}, timeout=max(15.0, svc.timeout_seconds))


@pytest.mark.parametrize("relative", [
    "account/nt_data/Pic/absent.png",
    "account/nt_data/other/image.png",
    "account/nt_data/Pic/../other/image.png",
])
async def test_missing_or_out_of_scope_napcat_cache_is_not_read(monkeypatch, tmp_path, relative) -> None:
    monkeypatch.setattr(config, "NAPCAT_DIR", tmp_path)
    outside = tmp_path / "qq/account/nt_data/other/image.png"
    outside.parent.mkdir(parents=True)
    outside.write_bytes(_fake_png_bytes())
    (outside.parent.parent / "Pic").mkdir()
    url = "https://gchat.qpic.cn/download?sample=expired"
    svc = _make_skill(downloader=Mock(side_effect=_VisionDownloadError("http 400")))
    api = SimpleNamespace(call=AsyncMock(return_value={
        "status": "ok", "retcode": 0, "data": {"url": url, "file": "/app/.config/QQ/" + relative},
    }))

    [result] = await svc.resolve_slots(api, [_image_slot("1:1", url=url, file="file-token")])

    assert result.status == "retryable_error"
    assert not svc._client.chat.completions.calls


# ============ 段提取 ============


def test_extract_image_segments_from_array_and_cq() -> None:
    svc = _make_skill()
    evt = {
        "message": [
            {"type": "text", "data": {"text": "看图"}},
            {"type": "image", "data": {"file": "f1", "url": "https://a/1.png"}},
            {"type": "face", "data": {"id": "14"}},
        ],
        "raw_message": "[CQ:image,file=f1,url=https://a/1.png]",
    }
    segs = svc.extract_visual_segments(evt)
    assert [s.segment_type for s in segs] == ["image", "face"]
    assert segs[0].url == "https://a/1.png"


def test_extract_preserves_order_and_dedupes() -> None:
    svc = _make_skill()
    evt = {
        "message": [
            {"type": "image", "data": {"url": "https://a/1.png"}},
            {"type": "image", "data": {"url": "https://a/2.png"}},
            {"type": "image", "data": {"url": "https://a/1.png"}},
        ]
    }
    segs = svc.extract_visual_segments(evt)
    assert [s.url for s in segs] == ["https://a/1.png", "https://a/2.png"]


# ============ create_slots_from_event ============


def test_create_slots_from_event_with_message_id() -> None:
    svc = _make_skill()
    evt = {"message_id": "987654321", "message": [{"type": "image", "data": {"url": "https://a/1.png"}}]}
    slots = svc.create_slots_from_event(evt)
    assert len(slots) == 1
    assert slots[0].slot_id == "987654321:1"
    assert slots[0].index == 1
    assert slots[0].status == "unresolved"


def test_create_slots_face_ready_locally() -> None:
    svc = _make_skill()
    evt = {"message_id": "1", "message": [{"type": "face", "data": {"id": "14"}}]}
    slots = svc.create_slots_from_event(evt)
    assert slots[0].status == "ready"
    assert "微笑" in slots[0].description


def test_create_slots_mface_summary_ready_locally() -> None:
    svc = _make_skill()
    evt = {"message_id": "1", "message": [{"type": "mface", "data": {"summary": "流泪"}}]}
    slots = svc.create_slots_from_event(evt)
    assert slots[0].status == "ready"
    assert "流泪" in slots[0].description


def test_create_slots_respects_max_images_per_message() -> None:
    svc = _make_skill()
    svc.max_images_per_message = 3
    evt = {"message_id": "1", "message": [{"type": "image", "data": {"url": f"https://a/{i}.png"}} for i in range(5)]}
    slots = svc.create_slots_from_event(evt)
    assert len(slots) == 3
    assert slots[0].slot_id == "1:1"
    assert slots[-1].slot_id == "1:3"


# ============ build_source_key ============


def test_build_source_key() -> None:
    assert build_source_key(_image_slot("s", segment_type="face", face_id="14")) == "face:14"
    assert build_source_key(_image_slot("s", segment_type="image", file_id="fid1")) == "image:fid:fid1"
    assert build_source_key(_image_slot("s", segment_type="image", url="https://a/1.png")).startswith("image:url:")
    assert build_source_key(_image_slot("s", segment_type="mface", file_id="mf")) == "mface:mf"


# ============ resolve_slots：成功 ============


@pytest.mark.asyncio
async def test_resolve_image_ready() -> None:
    client = _FakeClient()
    svc = _make_skill(content=client.chat.completions._content)
    svc._client = client
    slot = _image_slot("A:1", url="https://a/1.png", file="file-token")
    api = _FakeAPI()
    resolutions = await svc.resolve_slots(api, [slot])
    assert len(resolutions) == 1
    assert resolutions[0].slot_id == "A:1"
    assert resolutions[0].status == "ready"
    assert "一只猫" in resolutions[0].description
    assert client.chat.completions.calls[0]["max_tokens"] == 1600
    assert not api.calls


@pytest.mark.asyncio
async def test_resolve_face_and_mface_no_api() -> None:
    client = _FakeClient()
    svc = _make_skill()
    svc._client = client
    slots = [
        _image_slot("f:1", segment_type="face", face_id="14"),
        _image_slot("m:1", segment_type="mface", summary="流泪"),
    ]
    resolutions = await svc.resolve_slots(_FakeAPI(), slots)
    assert len(resolutions) == 2
    assert all(r.status == "ready" for r in resolutions)
    assert len(client.chat.completions.calls) == 0


@pytest.mark.asyncio
async def test_resolve_same_source_key_calls_api_once() -> None:
    client = _FakeClient()
    svc = _make_skill()
    svc._client = client
    slots = [_image_slot(f"m{i}:1", url="https://x/doge.png", file_id="doge") for i in range(3)]
    resolutions = await svc.resolve_slots(_FakeAPI(), slots)
    assert len(resolutions) == 3
    assert all(r.status == "ready" for r in resolutions)
    assert len(client.chat.completions.calls) == 1


@pytest.mark.asyncio
async def test_different_urls_same_bytes_api_once() -> None:
    client = _FakeClient()
    svc = _make_skill()
    svc._client = client
    slots = [_image_slot("a:1", url="https://a/1.png"), _image_slot("b:1", url="https://b/1.png")]
    resolutions = await svc.resolve_slots(_FakeAPI(), slots)
    assert len(resolutions) == 2
    assert all(r.status == "ready" for r in resolutions)
    assert len(client.chat.completions.calls) == 1


@pytest.mark.asyncio
async def test_singleflight_cross_session_concurrent() -> None:
    client = _FakeClient()
    svc = _make_skill()
    svc._client = client
    slot_a = _image_slot("ga:1", url="https://x/a.png")
    slot_b = _image_slot("gb:1", url="https://y/b.png")
    await asyncio.gather(svc.resolve_slots(_FakeAPI(), [slot_a]), svc.resolve_slots(_FakeAPI(), [slot_b]))
    assert len(client.chat.completions.calls) == 1


@pytest.mark.asyncio
async def test_concurrency_limited_by_max_concurrency() -> None:
    client = _FakeClient()
    svc = _make_skill()
    svc._client = client
    svc.max_concurrency = 2
    slots = [_image_slot(f"s{i}:1", url=f"https://a/{i}.png") for i in range(6)]
    resolutions = await svc.resolve_slots(_FakeAPI(), slots)
    assert len([r for r in resolutions if r.status == "ready"]) == 6
    assert client.chat.completions.peak <= 2


# ============ 失败映射 ============


@pytest.mark.asyncio
async def test_failure_mapping_no_misattribution() -> None:
    client = _FakeClient()
    calls = {"n": 0}
    distinct = _distinct_png_downloader()

    def _downloader(url: str) -> bytes:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("network down")
        return distinct(url)

    svc = _make_skill()
    svc._client = client
    svc._downloader = _downloader
    slots = [_image_slot("A:1", url="https://x/a.png"), _image_slot("B:1", url="https://x/b.png")]
    resolutions = await svc.resolve_slots(_FakeAPI(), slots)
    by_id = {r.slot_id: r for r in resolutions}
    assert by_id["A:1"].status == "retryable_error"
    assert by_id["A:1"].description != "一只猫"
    assert by_id["B:1"].status == "ready"
    assert "一只猫" in by_id["B:1"].description


@pytest.mark.asyncio
async def test_permanent_error_not_retried() -> None:
    svc = _make_skill(downloader=lambda url: b"not an image at all")
    slot = _image_slot("p:1", url="https://a/1.png")
    resolutions = await svc.resolve_slots(_FakeAPI(), [slot])
    assert resolutions[0].status == "permanent_error"
    # 已是 permanent_error 的 slot 不再处理
    slot.status = "permanent_error"
    resolutions2 = await svc.resolve_slots(_FakeAPI(), [slot])
    assert resolutions2 == []


@pytest.mark.asyncio
async def test_retryable_skip_until_retry_after() -> None:
    client = _FakeClient()
    now = {"ts": 1000.0}
    svc = _make_skill(clock=lambda: now["ts"])
    svc._client = client
    slot = _image_slot("r:1", url="https://a/1.png")
    slot.status = "retryable_error"
    slot.retry_after_ts = now["ts"] + 60.0
    # 未到 retry_after：跳过
    resolutions = await svc.resolve_slots(_FakeAPI(), [slot])
    assert resolutions == []
    assert len(client.chat.completions.calls) == 0
    # 超过 retry_after：重新处理
    now["ts"] += 61.0
    resolutions2 = await svc.resolve_slots(_FakeAPI(), [slot])
    assert len(resolutions2) == 1
    assert resolutions2[0].status == "ready"


# ============ apply_resolutions_to_slots ============


def test_apply_resolutions_to_slots_by_slot_id() -> None:
    svc = _make_skill()
    slots = [_image_slot("A:1", url="https://a/1.png"), _image_slot("B:1", url="https://b/1.png")]
    resolutions = [
        VisionResolution(slot_id="A:1", status="retryable_error", retry_after_ts=1100.0),
        VisionResolution(slot_id="B:1", status="ready", description="一只猫", content_hash="abc"),
    ]
    updated = svc.apply_resolutions_to_slots(slots, resolutions)
    assert updated[0].status == "retryable_error"
    assert updated[0].description == ""
    assert updated[1].status == "ready"
    assert updated[1].description == "一只猫"
    assert updated[1].content_hash == "abc"
    # 成功后释放 source
    assert updated[1].url == ""


def test_slot_to_dict_roundtrip() -> None:
    svc = _make_skill()
    slot = _image_slot("x:1", url="https://a/1.png", file_id="f1")
    d = slot.to_dict()
    assert d["slot_id"] == "x:1"
    assert d["status"] == "unresolved"


@pytest.mark.asyncio
async def test_resolve_concurrent_peak_gt_one() -> None:
    client = _FakeClient()
    svc = _make_skill(downloader=_distinct_png_downloader())
    svc._client = client
    svc.max_concurrency = 2
    # 6 张不同 content 的图片，必须真正并发（peak > 1）且不超过上限
    slots = [_image_slot(f"s{i}:1", url=f"https://a/{i}.png") for i in range(6)]
    resolutions = await svc.resolve_slots(_FakeAPI(), slots)
    assert len([r for r in resolutions if r.status == "ready"]) == 6
    assert 1 < client.chat.completions.peak <= 2


@pytest.mark.asyncio
async def test_image_too_large_is_permanent() -> None:
    log = _DummyLog()
    svc = _make_skill(log, downloader=lambda url: b"x" * 4096)
    svc.max_image_bytes = 1024
    slot = _image_slot("big:1", url="https://a/1.png?token=secret")
    resolutions = await svc.resolve_slots(_FakeAPI(), [slot])
    assert resolutions[0].status == "permanent_error"
    assert any("预处理上限" in entry and "3072" in entry for entry in log.records)
    assert all("token=secret" not in entry for entry in log.records)
    # permanent 后不再重复解析
    slot.status = "permanent_error"
    resolutions2 = await svc.resolve_slots(_FakeAPI(), [slot])
    assert resolutions2 == []


@pytest.mark.parametrize("overflow", ["bytes", "pixels"])
async def test_large_qq_image_is_reduced_before_model(monkeypatch, overflow):
    from cooper_bot.modules.vision import vision_skill

    original = io.BytesIO()
    Image.effect_noise((320, 320), 80).convert("RGB").save(original, format="JPEG", quality=95)
    source = "https://gchat.qpic.cn/download?appid=1407&fileid=large&rkey=expired"
    _mock_image_http(monkeypatch, -5503007, original.getvalue())
    svc = _make_skill(content='{"observation":"测试图片"}')
    svc._downloader = None
    svc.max_edge = 128
    if overflow == "bytes":
        svc.max_image_bytes = len(original.getvalue()) // 2
    else:
        monkeypatch.setattr(vision_skill, "MAX_IMAGE_PIXELS", 100_000)
    api = SimpleNamespace(call=AsyncMock(return_value=_rkey_response("current")))

    item = await svc.inspect_image_json(api, _image_slot("big:1", url=source), "检查图片", max_tokens=450)

    assert item == {"observation": "测试图片"}
    sent_url = svc._client.chat.completions.calls[0]["messages"][0]["content"][1]["image_url"]["url"]
    compressed = base64.b64decode(sent_url.partition(",")[2])
    assert len(compressed) <= svc.max_image_bytes
    with Image.open(io.BytesIO(compressed)) as resized:
        assert resized.format == "JPEG"
        assert resized.size == (128, 128)


async def test_image_over_decode_pixel_ceiling_is_rejected(monkeypatch):
    from cooper_bot.modules.vision import vision_skill

    original = io.BytesIO()
    Image.new("RGB", (20, 10)).save(original, format="PNG")
    monkeypatch.setattr(vision_skill, "_MAX_COMPRESSION_SOURCE_PIXELS", 100)
    log = _DummyLog()
    svc = _make_skill(log, downloader=lambda _: original.getvalue())

    result = await svc.resolve_slots(_FakeAPI(), [_image_slot("big:1", url="https://a/1.png")])

    assert result[0].status == "permanent_error"
    assert not svc._client.chat.completions.calls
    assert any("解码像素上限" in entry and "20×10" in entry for entry in log.records)


@pytest.mark.asyncio
async def test_retry_after_uses_configured_negative_ttl() -> None:
    client = _FakeClient()
    now = {"ts": 1000.0}
    svc = _make_skill(clock=lambda: now["ts"])
    svc._client = client
    svc.negative_cache_ttl = 10.0

    def _boom(_url: str) -> bytes:
        raise RuntimeError("network down")

    svc._downloader = _boom
    slot = _image_slot("r:1", url="https://a/1.png")
    resolutions = await svc.resolve_slots(_FakeAPI(), [slot])
    assert resolutions[0].status == "retryable_error"
    assert resolutions[0].retry_after_ts == 1010.0  # 使用配置值，而不是写死 60


@pytest.mark.asyncio
async def test_negative_ttl_zero_allows_immediate_retry() -> None:
    client = _FakeClient()
    now = {"ts": 1000.0}
    svc = _make_skill(clock=lambda: now["ts"])
    svc._client = client
    svc.negative_cache_ttl = 0.0

    def _boom(_url: str) -> bytes:
        raise RuntimeError("network down")

    svc._downloader = _boom
    slot = _image_slot("r:1", url="https://a/1.png")
    resolutions = await svc.resolve_slots(_FakeAPI(), [slot])
    assert resolutions[0].status == "retryable_error"
    assert resolutions[0].retry_after_ts <= 1000.0  # 立即重试


# ============ 描述长度上限（VISION_DESCRIPTION_MAX_CHARS）============

_VISION_MAX_CHARS_TARGET = "cooper_bot.modules.vision.vision_skill.VISION_DESCRIPTION_MAX_CHARS"


def test_description_max_chars_follows_config(monkeypatch) -> None:
    monkeypatch.setattr(_VISION_MAX_CHARS_TARGET, 123)

    assert _make_skill().description_max_chars == 123


def test_description_max_chars_falls_back_for_invalid_config(monkeypatch) -> None:
    # 0 / 空值回落到配置默认值 2400，负数至少变成 1，避免截断函数拿到 0 或负数。
    monkeypatch.setattr(_VISION_MAX_CHARS_TARGET, 0)
    assert _make_skill().description_max_chars == 2400

    monkeypatch.setattr(_VISION_MAX_CHARS_TARGET, -5)
    assert _make_skill().description_max_chars == 1


def test_formatted_description_is_truncated_to_configured_cap(monkeypatch) -> None:
    monkeypatch.setattr(_VISION_MAX_CHARS_TARGET, 30)
    svc = _make_skill()
    raw = json.dumps(
        {
            "kind": "聊天截图",
            "scene": "画面内容" * 40,
            "visible_text": "可见文字" * 40,
            "emotion": "轻松",
            "intent": "打招呼",
        },
        ensure_ascii=False,
    )

    out = svc._format_vision_text(raw)

    assert out
    assert len(out) <= 30


def test_larger_cap_yields_longer_description(monkeypatch) -> None:
    raw = json.dumps(
        {"kind": "照片", "scene": "内容" * 80, "visible_text": "", "emotion": "", "intent": ""},
        ensure_ascii=False,
    )

    monkeypatch.setattr(_VISION_MAX_CHARS_TARGET, 20)
    short = _make_skill()._format_vision_text(raw)

    monkeypatch.setattr(_VISION_MAX_CHARS_TARGET, 200)
    longer = _make_skill()._format_vision_text(raw)

    assert len(short) <= 20
    assert len(longer) > len(short)


def test_truncate_at_punctuation_prefers_sentence_boundary() -> None:
    from cooper_bot.modules.vision.vision_skill import _truncate_at_punctuation

    text = "甲" * 30 + "。" + "乙" * 30

    out = _truncate_at_punctuation(text, 35)

    assert out == "甲" * 30 + "。"
    assert len(out) <= 35
