"""Recognize the explicit /wechat command without feeding it to chat."""
from __future__ import annotations

import re

from cooper_bot.modules.ai.message_context import message_segments


_COMMAND = re.compile(r"^[/／]\s*([^\s]+)(?:\s+(.*))?$", re.S)
WECHAT_USAGE = "用法：引用一条包含 #快讯# 的合并转发，然后发送 /wechat。"


def parse_wechat_command(evt: dict, fallback_text: str = "") -> str | None:
    """Return command arguments for /wechat, or None when this is not that command.

    Only real text segments outside the quoted message count. Group @ segments
    (including the automatic mention added when quoting) are ignored.
    """
    parts: list[str] = []
    for source in (evt.get("message"), evt.get("raw_message")):
        segments = message_segments(source) if source else []
        if any(isinstance(segment, dict) and str(segment.get("type") or "").lower() == "text"
               for segment in segments):
            parts = [str((segment.get("data") or {}).get("text") or "")
                     for segment in segments
                     if isinstance(segment, dict) and str(segment.get("type") or "").lower() == "text"]
            break
    text = "".join(parts).strip()
    if not text:
        text = str(fallback_text or "").strip()
    match = _COMMAND.fullmatch(text)
    if not match or match.group(1).lower() != "wechat":
        return None
    return (match.group(2) or "").strip()
