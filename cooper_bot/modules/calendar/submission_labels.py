"""Store editorial labels and mirror confirmed alerts into the QQ labeling group."""
from __future__ import annotations

import asyncio
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from cooper_bot.core.config import DATABASES_DIR
from cooper_bot.modules.ai.message_context import (
    extract_reply_message_id, has_reply_segment, is_self_message, message_id, message_segments,
    positive_id, request_message_id,
)


SUBMISSION_LABEL_GROUP_ID = 764305015
_CHOICES = (
    "发QQ", "不发", "可发可不发偏发", "可发可不发偏不发", "发QQ+小红书", "发QQ+微信", "QQ+微信+小红书",
)
_OPTIONS = "\n".join(f"{index} {label}" for index, label in enumerate(_CHOICES, 1))


def _acknowledged(response):
    return (isinstance(response, dict) and response.get("status") == "ok"
            and type(response.get("retcode")) is int and response["retcode"] == 0)


class SubmissionLabelService:
    def __init__(self, log, *, db_path=None):
        self.log = log
        self.group_id = SUBMISSION_LABEL_GROUP_ID
        self.db_path = Path(db_path) if db_path is not None else DATABASES_DIR / "submission_labels.sqlite3"
        self._lock = asyncio.Lock()
        self.followup = None

    def _db(self, operation, *args):
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.db_path, timeout=5)) as conn:
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = FULL")
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS submission_mirrors (
                    id INTEGER PRIMARY KEY,
                    bot_id INTEGER NOT NULL,
                    group_id INTEGER NOT NULL,
                    message_id TEXT NOT NULL,
                    source_group_id INTEGER NOT NULL,
                    published_at INTEGER NOT NULL,
                    group_seq INTEGER NOT NULL,
                    body TEXT NOT NULL,
                    UNIQUE (bot_id, group_id, message_id)
                );
                CREATE INDEX IF NOT EXISTS submission_mirrors_by_time
                    ON submission_mirrors(bot_id, group_id, published_at DESC, id DESC);
                CREATE TABLE IF NOT EXISTS submission_labels (
                    id INTEGER PRIMARY KEY,
                    bot_id INTEGER NOT NULL,
                    group_id INTEGER NOT NULL,
                    message_id TEXT NOT NULL,
                    mirror_id INTEGER NOT NULL REFERENCES submission_mirrors(id),
                    user_id INTEGER NOT NULL,
                    marked_at INTEGER NOT NULL,
                    group_seq INTEGER NOT NULL,
                    choice INTEGER NOT NULL CHECK (choice BETWEEN 1 AND 7),
                    label TEXT NOT NULL,
                    UNIQUE (bot_id, group_id, message_id)
                );
                CREATE INDEX IF NOT EXISTS submission_labels_by_mirror
                    ON submission_labels(mirror_id, marked_at DESC, group_seq DESC, id DESC);
                CREATE VIEW IF NOT EXISTS current_submission_labels AS
                    SELECT label.* FROM submission_labels AS label
                    WHERE NOT EXISTS (
                        SELECT 1 FROM submission_labels AS newer
                        WHERE newer.mirror_id = label.mirror_id
                          AND (newer.marked_at, newer.group_seq, newer.id) > (label.marked_at, label.group_seq, label.id)
                    );
            """)
            if self.followup is not None:
                self.followup.ensure_schema(conn)
            with conn:
                return operation(conn, *args)

    async def publish(self, api, bot_id, source_group_id, body, *, origin=None):
        segments = [{"type": "text", "data": {"text": f"{body}\n\n\n{_OPTIONS}"}}]
        try:
            async with self._lock:
                stamp = int(time.time())
                response = await api.send_group_msg(self.group_id, segments)
                data = response.get("data") if _acknowledged(response) else None
                mid = request_message_id(data.get("message_id")) if isinstance(data, dict) else None
                if mid is None:
                    self.log.warning("疑似投稿标注群转发未确认")
                    return
                stamp, group_seq = await self._publication_info(api, bot_id, mid, stamp)
                await asyncio.to_thread(
                    self._db, self._record_mirror, (bot_id, self.group_id, str(mid), source_group_id, stamp, group_seq, body),
                    origin,
                )
        except Exception as error:
            self.log.warning(f"疑似投稿标注群转发或登记失败 ({type(error).__name__})")

    async def _publication_info(self, api, bot_id, mid, fallback_stamp):
        try:
            response = await api.call("get_msg", {"message_id": mid}, timeout=2.0)
        except Exception:
            return fallback_stamp, 0
        data = response.get("data") if _acknowledged(response) else None
        if (not isinstance(data, dict) or request_message_id(data.get("message_id")) != mid
                or positive_id(data.get("group_id")) != self.group_id or positive_id(data.get("user_id")) != bot_id):
            return fallback_stamp, 0
        return positive_id(data.get("time")) or fallback_stamp, positive_id(data.get("real_seq")) or 0

    def _record_mirror(self, conn, row, origin):
        cursor = conn.execute("""
            INSERT OR IGNORE INTO submission_mirrors
                (bot_id, group_id, message_id, source_group_id, published_at, group_seq, body)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, row)
        if (cursor.rowcount == 1 and origin is not None and self.followup is not None
                and row[3] == self.followup.group_id):
            self.followup.record_source(conn, cursor.lastrowid, origin)

    async def observe_event(self, api, event):
        if (event.get("post_type") != "message" or event.get("message_type") != "group"
                or positive_id(event.get("group_id")) != self.group_id or is_self_message(event)):
            return
        bot_id, user_id = positive_id(event.get("self_id")), positive_id(event.get("user_id"))
        stamp, mid = positive_id(event.get("time")), message_id(event.get("message_id"))
        if not (bot_id and user_id and stamp and mid):
            return
        quoted = extract_reply_message_id(event)
        if not quoted and has_reply_segment(event):
            return
        parts = []
        for segment in message_segments(event.get("message"), event.get("raw_message")):
            if not isinstance(segment, dict) or not isinstance(data := segment.get("data"), dict):
                return
            kind = segment.get("type")
            if kind == "text" and isinstance(data.get("text"), str):
                parts.append(data["text"])
            elif kind != "reply" and not (kind == "at" and quoted and positive_id(data.get("qq")) == bot_id):
                return
        digit = "".join(parts).strip()
        if digit not in {"1", "2", "3", "4", "5", "6", "7"}:
            return
        choice = int(digit)
        label = _CHOICES[choice - 1]
        group_seq = positive_id(event.get("real_seq")) or 0
        try:
            async with self._lock:
                original = await asyncio.to_thread(
                    self._db, self._record_label, bot_id, self.group_id, quoted, mid, user_id, stamp, group_seq, choice, label,
                )
        except (OSError, sqlite3.Error) as error:
            self.log.warning(f"疑似投稿标注落盘失败 ({type(error).__name__})")
            return
        if original is None:
            return
        reply = [{"type": "reply", "data": {"id": original}},
                 {"type": "text", "data": {"text": f"已标记为：【{label}】"}}]
        try:
            response = await api.send_group_msg(self.group_id, reply)
        except Exception as error:
            self.log.warning(f"疑似投稿标注确认回复失败 ({type(error).__name__})")
        else:
            if not _acknowledged(response):
                self.log.warning("疑似投稿标注已保存，确认回复未送达")

    def _record_label(self, conn, bot_id, group_id, quoted, mid, user_id, stamp, group_seq, choice, label):
        if quoted:
            target = conn.execute(
                "SELECT id, message_id FROM submission_mirrors WHERE bot_id=? AND group_id=? AND message_id=?",
                (bot_id, group_id, quoted),
            ).fetchone()
        else:
            target = conn.execute("""
                SELECT id, message_id FROM submission_mirrors WHERE bot_id=? AND group_id=? AND published_at<=?
                  AND (?=0 OR group_seq=0 OR group_seq<?)
                ORDER BY published_at DESC, id DESC LIMIT 1
            """, (bot_id, group_id, stamp, group_seq, group_seq)).fetchone()
        if target is None:
            return None
        cursor = conn.execute("""
            INSERT OR IGNORE INTO submission_labels
                (bot_id, group_id, message_id, mirror_id, user_id, marked_at, group_seq, choice, label)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (bot_id, group_id, mid, target[0], user_id, stamp, group_seq, choice, label))
        if cursor.rowcount == 1 and self.followup is not None:
            self.followup.record_label(conn, target[0], cursor.lastrowid, stamp, choice)
        return target[1] if cursor.rowcount == 1 else None
