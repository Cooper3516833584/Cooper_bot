from __future__ import annotations

import asyncio
import ipaddress
import json
import re
import socket
from dataclasses import dataclass
from typing import Literal
from urllib.parse import urljoin

import aiohttp
from aiohttp.helpers import is_ip_address
from bs4 import BeautifulSoup
from yarl import URL


MAX_LINKS = 3
_URL = re.compile(r'https?://[^\s<>"\[\]，。！？；（）【】]+', re.I)
_MAX_PAGE_BYTES = 192 * 1024
_FAKE_IP_POOL = ipaddress.ip_network("198.18.0.0/15")
_WECHAT_HOST = "mp.weixin.qq.com"
_WECHAT_SHORT_PATH = re.compile(r"/s/([A-Za-z0-9_-]+)/?")
_WECHAT_LONG_FIELDS = {"__biz": r"[A-Za-z0-9+/=_-]+", "mid": r"[0-9]+",
                       "idx": r"[0-9]+", "sn": r"[0-9a-fA-F]{32}"}
_WECHAT_VERIFICATION = ("环境异常", "当前环境异常", "访问环境异常", "完成验证后即可继续访问", "请在微信客户端打开")


@dataclass(frozen=True)
class LinkPreview:
    status: Literal["body", "metadata", "verification", "unavailable"] = "unavailable"
    text: str = ""


def _public_ip(value):
    ip = ipaddress.ip_address(value)
    if ip.version == 6:
        if ip.ipv4_mapped is not None:
            return _public_ip(ip.ipv4_mapped)
        if ip not in ipaddress.ip_network("2000::/3") or ip.sixtofour or ip.teredo or ip.scope_id:
            return False
    return ip.is_global and not ip.is_multicast and not ip.is_reserved


def _web_url(value):
    if not isinstance(value, str):
        return ""
    value = value.strip().rstrip(".,!?;:)}]")
    if len(value) > 2048 or any(char.isspace() or ord(char) < 32 or char == "\\" for char in value):
        return ""
    try:
        parts = URL(value)
        host = parts.raw_host
        if (parts.scheme not in {"http", "https"} or not host or parts.raw_user is not None
                or parts.port not in {None, 80, 443} or "%" in host or "." not in host and ":" not in host):
            return ""
        try:
            if not _public_ip(host):
                return ""
        except ValueError:
            if is_ip_address(host):
                return ""  # aiohttp can bypass the resolver for noncanonical IP literals.
    except ValueError:
        return ""
    return str(parts.with_fragment(None))


def _cards(segments):
    for segment in segments:
        if not isinstance(segment, dict) or segment.get("type") not in {"share", "link", "json"}:
            continue
        data = segment.get("data")
        if not isinstance(data, dict):
            continue
        if segment["type"] != "json":
            yield data
            continue
        raw = data.get("data")
        if isinstance(raw, str) and len(raw) <= 32_000:
            try:
                raw = json.loads(raw)
            except (ValueError, RecursionError):
                continue
        if not isinstance(raw, dict):
            continue
        meta = raw.get("meta")
        if isinstance(meta, dict):
            for field in ("news", "detail_1", "miniapp", "feed"):
                if isinstance(meta.get(field), dict):
                    yield meta[field]
        yield raw


def wechat_article_key(url):
    parts = URL(url)
    if parts.raw_host != _WECHAT_HOST:
        return ""
    if match := _WECHAT_SHORT_PATH.fullmatch(parts.path):
        return f"https://{_WECHAT_HOST}/s/{match[1]}"
    if parts.path not in {"/s", "/s/"}:
        return ""
    identity = {}
    for field, pattern in _WECHAT_LONG_FIELDS.items():
        values = parts.query.getall(field, ())
        if len(values) != 1 or not re.fullmatch(pattern, values[0]):
            return url
        identity[field] = values[0]
    return str(URL.build(scheme="https", host=_WECHAT_HOST, path="/s", query=identity))


def link_key(url):
    return wechat_article_key(url) or url


def without_links(text):
    return _URL.sub(" ", text)


def link_details(text, segments):
    urls = [_web_url(match[0]) for match in _URL.finditer(text)]
    cards = {}
    for card in _cards(segments):
        url = next((url for field in ("jumpUrl", "jump_url", "url", "qqdocurl", "link")
                    if (url := _web_url(card.get(field)))), "")
        if not url:
            continue
        urls.append(url)
        summary = " ".join(value[:300] for field in ("title", "desc", "description", "content")
                           if isinstance(value := card.get(field), str) and value.strip() != url).strip()
        if summary:
            cards.setdefault(link_key(url), []).append(summary)
    distinct = {}
    for url in filter(None, urls):
        distinct.setdefault(link_key(url), url)
    return tuple(distinct.values())[:MAX_LINKS], {
        key: "\n".join(dict.fromkeys(summaries))[:700] for key, summaries in cards.items()
    }


def card_summary(cards):
    return "\n".join(dict.fromkeys(cards.values()))[:700]


def link_material(text, segments, *, summary_urls=None):
    urls, cards = link_details(text, segments)
    if summary_urls is not None:
        keys = {link_key(url) for url in summary_urls}
        cards = {key: summary for key, summary in cards.items() if key in keys}
    return urls, card_summary(cards)


class _PublicResolver(aiohttp.abc.AbstractResolver):
    async def resolve(self, host, port=0, family=socket.AF_UNSPEC):
        addresses = await asyncio.get_running_loop().getaddrinfo(host, port, family=family, type=socket.SOCK_STREAM)
        allowed = [
            {"hostname": host, "host": address[0], "port": address[1], "family": address_family,
             "proto": protocol, "flags": socket.AI_NUMERICHOST}
            for address_family, _, protocol, _, address in addresses if _public_ip(address[0])
        ]
        if not allowed and any(ipaddress.ip_address(entry[4][0]) in _FAKE_IP_POOL for entry in addresses):
            allowed = await self._resolve_proxy_dns(host, port, family)
        if not allowed:
            raise OSError("no public address")
        return allowed

    @staticmethod
    async def _resolve_proxy_dns(host, port, family):
        # Fake-IP entries are proxy routing addresses. Resolve and pin a real public address.
        query_type, address_family = (28, socket.AF_INET6) if family == socket.AF_INET6 else (1, socket.AF_INET)
        headers = {"Accept": "application/dns-json"}
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3), trust_env=False) as session:
                async with session.get("https://1.1.1.1/dns-query", headers=headers, allow_redirects=False,
                                       params={"name": host, "type": query_type}) as response:
                    if response.status != 200:
                        return []
                    data = await response.json(content_type=None)
            return [{"hostname": host, "host": answer["data"], "port": port, "family": address_family,
                     "proto": socket.IPPROTO_TCP, "flags": socket.AI_NUMERICHOST}
                    for answer in data.get("Answer", []) if answer.get("type") == query_type
                    and _public_ip(answer["data"])]
        except (TimeoutError, aiohttp.ClientError, OSError, ValueError):
            return []

    async def close(self):
        pass


def _page_text(raw, charset):
    soup = BeautifulSoup(raw, "html.parser", from_encoding=charset)
    pieces = [soup.title.get_text(" ", strip=True) if soup.title else ""]
    for attrs in ({"property": "og:title"}, {"property": "og:description"}, {"name": "description"}):
        tag = soup.find("meta", attrs=attrs)
        if tag and isinstance(tag.get("content"), str):
            pieces.append(tag["content"].strip())
    for tag in soup(["script", "style", "noscript", "svg", "nav", "iframe"]):
        tag.decompose()
    body = soup.find(id="js_content") or soup.find("article") or soup.body
    if body:
        pieces.append(body.get_text(" ", strip=True))
    return "\n".join(dict.fromkeys(value for value in pieces if value))[:1000]


def _wechat_preview(raw, charset):
    soup = BeautifulSoup(raw, "html.parser", from_encoding=charset)
    heading = soup.find(id="activity-name")
    title = heading.get_text(" ", strip=True) if heading else ""
    pieces = [title]
    for attrs in ({"property": "og:title"}, {"property": "og:description"}, {"name": "description"}):
        tag = soup.find("meta", attrs=attrs)
        if tag and isinstance(tag.get("content"), str):
            pieces.append(tag["content"].strip())
    node = soup.find(id="js_content")
    body = node.get_text(" ", strip=True) if node else ""
    visible = soup.get_text(" ", strip=True)[:1200]
    if body and (title or not body.startswith(_WECHAT_VERIFICATION)):
        if not any(pieces) and soup.title:
            pieces.append(soup.title.get_text(" ", strip=True))
        pieces.append(body)
        return LinkPreview("body", "\n".join(dict.fromkeys(filter(None, pieces)))[:1000])
    if any(marker in value for marker in _WECHAT_VERIFICATION for value in (visible, *pieces)):
        return LinkPreview("verification")
    if any(pieces):
        return LinkPreview("metadata", "\n".join(dict.fromkeys(filter(None, pieces)))[:1000])
    return LinkPreview()


async def read_link_preview(url):
    connector = aiohttp.TCPConnector(resolver=_PublicResolver(), use_dns_cache=False)
    headers = {"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml,text/plain",
               "Accept-Encoding": "identity"}
    wechat_article = False
    try:
        async with asyncio.timeout(8), aiohttp.ClientSession(
            connector=connector, trust_env=False, headers=headers, auto_decompress=False,
            cookie_jar=aiohttp.DummyCookieJar(),
        ) as session:
            for _ in range(4):
                url = _web_url(url)
                if not url:
                    break
                parts = URL(url)
                wechat_article = wechat_article or bool(wechat_article_key(url))
                if parts.raw_host == _WECHAT_HOST and parts.path.startswith("/mp/wappoc_appmsgcaptcha"):
                    return LinkPreview("verification")
                async with session.get(url, allow_redirects=False) as response:
                    location = response.headers.get("Location")
                    if response.status in {301, 302, 303, 307, 308} and location:
                        url = urljoin(url, location)
                        continue
                    if (response.status != 200 or response.content_type not in
                            {"text/html", "application/xhtml+xml", "text/plain"}):
                        break
                    raw = bytearray()
                    async for chunk in response.content.iter_chunked(8192):
                        raw += chunk[:_MAX_PAGE_BYTES - len(raw)]
                        if len(raw) >= _MAX_PAGE_BYTES:
                            break
                    if wechat_article:
                        return await asyncio.to_thread(_wechat_preview, bytes(raw), response.charset)
                    if response.content_type == "text/plain":
                        preview = raw.decode(response.charset or "utf-8", errors="replace")[:1000]
                    else:
                        preview = await asyncio.to_thread(_page_text, bytes(raw), response.charset)
                    return LinkPreview("body", preview) if preview else LinkPreview()
    except (TimeoutError, aiohttp.ClientError, LookupError, OSError, ValueError):
        pass
    return LinkPreview()
