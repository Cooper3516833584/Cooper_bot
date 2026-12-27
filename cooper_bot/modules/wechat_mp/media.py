"""Safe image acquisition and local preparation for WeChat draft uploads."""
from __future__ import annotations

from dataclasses import dataclass
from io import BytesIO
from pathlib import PurePosixPath
from pathlib import Path
import re
from urllib.parse import urlsplit

import aiohttp
from PIL import Image, ImageOps, UnidentifiedImageError

from cooper_bot.core import config
from cooper_bot.modules.vision.vision_skill import _refresh_qq_group_image_url
from .content import ImageRef


MAX_SOURCE_BYTES = 32 * 1024 * 1024
MAX_SOURCE_PIXELS = 50_000_000
WECHAT_UPLOAD_BYTES = 1_000_000
MAX_UPLOAD_EDGE = 2400
_PNG_UPLOAD_EDGE = 2200
_NAPCAT_QQ_MOUNT = "/app/.config/QQ"


class MediaError(RuntimeError):
    """Media cannot be safely obtained or made suitable for upload."""


@dataclass(frozen=True)
class PreparedImage:
    data: bytes
    filename: str
    content_type: str

    @property
    def size(self) -> int:
        return len(self.data)


def _stem(name: str) -> str:
    stem = re.sub(r"[^A-Za-z0-9_-]+", "_", Path(name or "image").stem).strip("_")
    return stem[:40] or "image"


def _as_simply_rgb(im: Image.Image) -> Image.Image:
    if im.mode in ("RGBA", "LA") or (im.mode == "P" and "transparency" in im.info):
        rgba = im.convert("RGBA")
        canvas = Image.new("RGB", rgba.size, (255, 255, 255))
        canvas.paste(rgba, mask=rgba.getchannel("A"))
        return canvas
    if im.mode not in ("RGB", "L"):
        return im.convert("RGB")
    return im


def _save(image: Image.Image, fmt: str, **kwargs) -> bytes:
    out = BytesIO()
    image.save(out, format=fmt, **kwargs)
    return out.getvalue()


def _scale_long_edge(image: Image.Image, edge: int) -> Image.Image:
    longest = max(image.size)
    if longest <= edge:
        return image
    size = tuple(max(1, round(length * edge / longest)) for length in image.size)
    return image.resize(size, Image.Resampling.LANCZOS)


def prepare_image(raw: bytes, name: str = "image", *, attachment: bool = False) -> PreparedImage:
    """Return an uploadable JPEG/PNG below 1 MB; never modify the source file."""
    if not isinstance(raw, (bytes, bytearray)) or not raw:
        raise MediaError("图片为空")
    if len(raw) > MAX_SOURCE_BYTES:
        raise MediaError("图片原文件过大")
    try:
        with Image.open(BytesIO(raw)) as probe:
            fmt = str(probe.format or "").upper()
            if attachment and fmt not in {"JPEG", "PNG"}:
                raise MediaError("图片附件实际格式不是 JPG 或 PNG")
            if probe.width <= 0 or probe.height <= 0 or probe.width * probe.height > MAX_SOURCE_PIXELS:
                raise MediaError("图片尺寸异常或过大")
            if int(getattr(probe, "n_frames", 1) or 1) > 1:
                raise MediaError("暂不支持动图")
            direct = (fmt in ("JPEG", "PNG") and len(raw) < WECHAT_UPLOAD_BYTES
                      and max(probe.size) <= MAX_UPLOAD_EDGE)
            if direct and probe.mode in (("RGB", "L") if fmt == "JPEG" else ("RGB", "RGBA", "L", "LA", "P")):
                probe.load()
                return PreparedImage(bytes(raw), (_stem(name) + (".jpg" if fmt == "JPEG" else ".png")),
                                     "image/jpeg" if fmt == "JPEG" else "image/png")

            probe.thumbnail((MAX_UPLOAD_EDGE, MAX_UPLOAD_EDGE), Image.Resampling.LANCZOS)
            image = ImageOps.exif_transpose(probe)
            longest = max(image.size)
            has_alpha = image.mode in ("RGBA", "LA") or (image.mode == "P" and "transparency" in image.info)
            # First try to retain lossless text/line art in PNG without exceeding the limit.
            if fmt in ("PNG", "GIF", "WEBP", "BMP", "TIFF") or has_alpha:
                candidate = image.convert("RGBA" if has_alpha else "RGB")
                edge = min(longest, _PNG_UPLOAD_EDGE)
                while edge >= min(longest, 480):
                    resized = _scale_long_edge(candidate, edge)
                    data = _save(resized, "PNG", optimize=True, compress_level=9)
                    if len(data) < WECHAT_UPLOAD_BYTES:
                        return PreparedImage(data, _stem(name) + ".png", "image/png")
                    if edge <= 480:
                        break
                    edge = max(480, int(edge * 0.85))

            rgb = _as_simply_rgb(image)
            edge = longest
            quality = 90
            while edge >= min(longest, 320):
                resized = _scale_long_edge(rgb, edge)
                for q in (quality, 82, 74):
                    data = _save(resized, "JPEG", quality=q, optimize=True, progressive=False)
                    if len(data) < WECHAT_UPLOAD_BYTES:
                        return PreparedImage(data, _stem(name) + ".jpg", "image/jpeg")
                if edge <= 320:
                    break
                edge = max(320, int(edge * 0.85))
                quality = 88
    except MediaError:
        raise
    except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError) as exc:
        raise MediaError("图片无法识别或格式不受支持") from exc
    raise MediaError("图片压到 1 MB 以内后仍无法达到上传规格")


def _local_napcat_path(src: str) -> Path | None:
    raw = src.removeprefix("file://")
    if not raw.startswith(_NAPCAT_QQ_MOUNT + "/"):
        return None
    try:
        relative = PurePosixPath(raw).relative_to(_NAPCAT_QQ_MOUNT)
        if any(part.endswith((".", " ")) or any(c in part for c in "\\:\0") for part in relative.parts):
            return None
        temp = PurePosixPath(config.NAPCAT_TEMP_CONTAINER_DIR).relative_to(_NAPCAT_QQ_MOUNT)
        if relative.is_relative_to(temp):
            root = Path(config.NAPCAT_TEMP_HOST_DIR).resolve()
            parts = relative.relative_to(temp).parts
        elif len(relative.parts) > 3 and relative.parts[1:3] in (("nt_data", "Pic"), ("nt_data", "Emoji")):
            root = (config.NAPCAT_DIR / "qq").resolve().joinpath(*relative.parts[:3])
            if root.resolve() != root:
                return None
            parts = relative.parts[3:]
        else:
            return None
        target = root.joinpath(*parts).resolve()
        target.relative_to(root)
        return target
    except (ValueError, OSError):
        return None


class QQImageReader:
    """Resolve QQ image sources without honoring arbitrary local paths from forwarded content."""

    def __init__(self, *, timeout: float = 20.0):
        self.timeout = float(timeout)

    async def _fetch(self, url: str) -> bytes:
        if not re.match(r"^https?://", url, flags=re.I):
            raise MediaError("不支持的图片地址")
        timeout = aiohttp.ClientTimeout(total=self.timeout)
        try:
            async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as session:
                async with session.get(url, allow_redirects=False, headers={"User-Agent": "Mozilla/5.0"}) as response:
                    if response.status != 200:
                        raise MediaError("配图下载失败")
                    chunks: list[bytes] = []
                    total = 0
                    async for chunk in response.content.iter_chunked(64 * 1024):
                        total += len(chunk)
                        if total > MAX_SOURCE_BYTES:
                            raise MediaError("配图原文件过大")
                        chunks.append(chunk)
            if not chunks:
                raise MediaError("配图为空")
            return b"".join(chunks)
        except MediaError:
            raise
        except (aiohttp.ClientError, TimeoutError, OSError) as exc:
            raise MediaError("配图下载失败") from exc

    @staticmethod
    def _read_local(path: Path) -> bytes:
        try:
            if not path.is_file():
                raise MediaError("配图本地缓存不存在")
            with path.open("rb") as handle:
                data = handle.read(MAX_SOURCE_BYTES + 1)
            if len(data) > MAX_SOURCE_BYTES:
                raise MediaError("配图原文件过大")
            return data
        except MediaError:
            raise
        except OSError as exc:
            raise MediaError("配图本地缓存读取失败") from exc

    async def _read_remote(self, api, url: str) -> bytes:
        try:
            return await self._fetch(url)
        except MediaError:
            refreshed = await _refresh_qq_group_image_url(api, url)
            if not refreshed:
                raise
            return await self._fetch(refreshed)

    async def _read_attachment(self, api, image: ImageRef) -> bytes:
        declared_size = image.file_size.lstrip("0") or "0"
        if declared_size.isascii() and declared_size.isdecimal() and (
            len(declared_size) > len(str(MAX_SOURCE_BYTES)) or int(declared_size) > MAX_SOURCE_BYTES
        ):
            raise MediaError("图片附件原文件过大")
        scene, _, peer = image.attachment_scope.partition(":")
        if scene not in {"group", "private"} or not peer.isdecimal() or not image.file_id:
            raise MediaError("图片附件的来源会话无法核验")
        params = {"file_id": image.file_id}
        if scene == "group":
            params["group_id"] = int(peer)
        response = await api.call(f"get_{scene}_file_url", params, timeout=self.timeout)
        data = response.get("data") if (isinstance(response, dict) and response.get("status") == "ok"
                                        and response.get("retcode") == 0) else None
        url = str(data.get("url") or "") if isinstance(data, dict) else ""
        try:
            parsed = urlsplit(url)
            host = parsed.hostname or ""
            valid = (parsed.scheme in {"https", "http"} and not parsed.username and not parsed.password
                     and parsed.port in {None, 80, 443}
                     and any(host == domain or host.endswith("." + domain) for domain in ("qq.com", "qpic.cn")))
        except ValueError:
            valid = False
        if not valid:
            raise MediaError("无法从 QQ 获取图片附件，请重新发送图片")
        return await self._fetch(url)

    async def read(self, api, image: ImageRef) -> bytes:
        if image.attachment_scope:
            return await self._read_attachment(api, image)
        if image.url and re.match(r"^https?://", image.url, flags=re.I):
            try:
                return await self._read_remote(api, image.url)
            except MediaError:
                pass
        call = getattr(api, "call", None)
        if not callable(call):
            raise MediaError("无法取得配图")
        for token in (image.file, image.file_id):
            if not token:
                continue
            try:
                response = await call("get_image", {"file": token}, timeout=max(15.0, self.timeout))
            except Exception:
                response = None
            if not isinstance(response, dict) or response.get("status") != "ok" or response.get("retcode") != 0:
                continue
            data = response.get("data") if isinstance(response.get("data"), dict) else {}
            for key in ("url",):
                value = str(data.get(key) or "")
                if value:
                    try:
                        return await self._read_remote(api, value)
                    except MediaError:
                        pass
            for key in ("file", "file_path", "path"):
                target = _local_napcat_path(str(data.get(key) or ""))
                if target is not None:
                    try:
                        return self._read_local(target)
                    except MediaError:
                        pass
        raise MediaError("无法取得配图，请确认转发中的图片仍可访问")
