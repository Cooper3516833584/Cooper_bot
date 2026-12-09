"""Identify and classify QQ deliveries before they can trigger side effects."""
from __future__ import annotations

import time

from cooper_bot.commands import is_known_explicit_command
from cooper_bot.core.router import get_files
from cooper_bot.modules.ai.message_context import message_id, positive_id, session_key_from_onebot_event
from cooper_bot.modules.history.recovery_store import RECOVERY_WINDOW_SECONDS


_RECOVERABLE_QUERIES = frozenset({"find", "help", "h", "ping", "whoami"})


def command_name(text):
    if text.startswith(("/", "／")):
        parts = text[1:].strip().split(maxsplit=1)
        if parts:
            return parts[0].lower()
    return ""


def replay_mode(event, text):
    if get_files(event):
        return "file"
    name = command_name(text)
    if name in _RECOVERABLE_QUERIES and is_known_explicit_command(text):
        return "query"
    if name or (event.get("message_type") == "private" and
                (text.lower() in {"done", "y", "yes", "n", "no"} or text.isdecimal())):
        return "confirm"
    return ""


def delivery_key(event):
    if event.get("post_type") == "message":
        scope = session_key_from_onebot_event(event)
        ref = message_id(event.get("message_id"))
        if scope and ref:
            return scope, "message", ref
    if event.get("post_type") == "notice" and event.get("notice_type") == "group_upload":
        group = positive_id(event.get("group_id"))
        files = get_files(event)
        if group and files and files[0]["file_id"]:
            return f"group:{group}", "group_upload", files[0]["file_id"]
    return None


def mark_replay(event, connected_at, text):
    event.pop("_qq_replayed", None)
    if event.get("post_type") != "message" and event.get("notice_type") != "group_upload":
        return True
    stamp = positive_id(event.get("time"))
    if not stamp and delivery_key(event):
        return False
    now = time.time()
    replayed = stamp and (stamp < connected_at or stamp < now - 120)
    if not replayed:
        return True
    if stamp < now - RECOVERY_WINDOW_SECONDS or delivery_key(event) is None:
        return False
    mode = replay_mode(event, text)
    if not mode:
        return False
    event["_qq_replayed"] = mode
    return True
