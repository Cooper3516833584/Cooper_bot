"""Local, bounded QQ context and recovery metadata."""
from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from cooper_bot.core.config import CHAT_CONTEXT_RETENTION_SECONDS
from cooper_bot.modules.ai.message_context import normalize_onebot_event, positive_id

RECOVERY_WINDOW_SECONDS = 72 * 60 * 60


class RecoveryStore:
    def __init__(self, path):
        self.path = Path(path)
        self._lock = asyncio.Lock()
        self._next_cleanup = 0.0
        self._context_start = None

    async def _run(self, operation, *args):
        async with self._lock:
            return await asyncio.to_thread(self._run_sync, operation, args)

    def _run_sync(self, operation, args):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=5)) as conn, conn:
            conn.execute("PRAGMA synchronous = FULL")
            conn.execute("PRAGMA secure_delete = ON")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS context (
                    bot TEXT, scene TEXT, target TEXT, mid TEXT, stamp INTEGER, payload TEXT,
                    PRIMARY KEY (bot, scene, target, mid)
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS context_time ON context(bot, scene, target, stamp)")
            conn.execute("CREATE INDEX IF NOT EXISTS context_expiry ON context(stamp)")
            conn.execute("CREATE TABLE IF NOT EXISTS recovery_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS pending_handin (
                    bot TEXT, user TEXT, updated INTEGER, payload TEXT, PRIMARY KEY (bot, user)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS recovery_actions (
                    bot TEXT, scope TEXT, kind TEXT, ref TEXT, stamp INTEGER, status TEXT,
                    PRIMARY KEY (bot, scope, kind, ref)
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS recovery_actions_expiry ON recovery_actions(stamp)")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS recovery_scans (
                    bot TEXT, scope TEXT, cutoff INTEGER NOT NULL, cursor TEXT NOT NULL,
                    PRIMARY KEY (bot, scope)
                )
            """)
            now = time.time()
            if self._context_start is None:
                conn.execute("INSERT OR IGNORE INTO recovery_meta VALUES ('context_start', ?)", (int(now),))
                conn.execute("INSERT OR IGNORE INTO recovery_meta VALUES ('action_start', ?)", (int(now),))
                start = conn.execute("SELECT value FROM recovery_meta WHERE key='context_start'").fetchone()[0]
            else:
                start = self._context_start
            cleanup_due = now >= self._next_cleanup
            if cleanup_due:
                conn.execute("DELETE FROM context WHERE stamp < ?", (now - CHAT_CONTEXT_RETENTION_SECONDS,))
                conn.execute("DELETE FROM pending_handin WHERE updated < ?", (now - RECOVERY_WINDOW_SECONDS,))
                conn.execute("DELETE FROM recovery_actions WHERE stamp < ?", (now - RECOVERY_WINDOW_SECONDS,))
                conn.execute("DELETE FROM recovery_scans WHERE cutoff < ?", (now - RECOVERY_WINDOW_SECONDS,))
            result = operation(conn, *args)
        self._context_start = start
        if cleanup_due:
            self._next_cleanup = now + 60
        return result

    async def cleanup_loop(self, log):
        while True:
            try:
                await self._run(lambda conn: None)
            except (OSError, sqlite3.Error) as exc:
                log.warning(f"QQ 上下文清理失败: {type(exc).__name__}")
            await asyncio.sleep(60)

    async def context_floor(self):
        if self._context_start is None:
            await self._run(lambda conn: None)
        return self._context_start - 1800

    @staticmethod
    def _context_row(event):
        normalized = normalize_onebot_event(event)
        bot = positive_id(event.get("self_id"))
        stamp = positive_id(event.get("time"))
        now = time.time()
        if not normalized or not bot or not stamp or not now - CHAT_CONTEXT_RETENTION_SECONDS <= stamp <= now:
            return
        key, item = normalized
        scene, target = key.split(":", 1)
        speaker = item["_speaker"]
        own = item["role"] == "assistant"
        author = bot if own else speaker["user_id"]
        payload = {
            "post_type": "message_sent" if own else "message",
            "message_type": scene, "self_id": bot, "user_id": author, "time": stamp,
            "message_id": item["_msg_id"],
            "sender": {key: speaker[key] for key in ("nickname", "card") if key in speaker},
            "message": [{"type": "text", "data": {"text": item["content"]}}],
        }
        payload["group_id" if scene == "group" else "target_id"] = int(target)
        if item.get("_reply_to"):
            payload["message"].append({"type": "reply", "data": {"id": item["_reply_to"]}})
        return str(bot), scene, target, item["_msg_id"], stamp, json.dumps(payload, ensure_ascii=False)

    async def observe(self, event, *, confirmed_send=False):
        row = self._context_row(event)
        if row:
            await self._run(self._save_context, row, confirmed_send)

    async def observe_batch(self, events):
        rows = [row for event in events if (row := self._context_row(event))]
        if rows:
            await self._run(self._save_batch, rows)

    @classmethod
    def _save_batch(cls, conn, rows):
        for row in rows:
            cls._save_context(conn, row, True)

    @staticmethod
    def _save_context(conn, row, confirmed_send):
        clause = ("DO NOTHING" if confirmed_send else
                  "DO UPDATE SET stamp=excluded.stamp, payload=excluded.payload WHERE excluded.stamp <= context.stamp")
        conn.execute(f"INSERT INTO context VALUES (?,?,?,?,?,?) ON CONFLICT(bot,scene,target,mid) {clause}", row)

    async def context(self, bot, scene, target, lower, upper, limit):
        return await self._run(self._read_context, str(bot), scene, str(target), lower, upper, limit)

    @staticmethod
    def _read_context(conn, bot, scene, target, lower, upper, limit):
        start = conn.execute("SELECT value FROM recovery_meta WHERE key='context_start'").fetchone()[0]
        rows = conn.execute(
            "SELECT payload FROM context WHERE bot=? AND scene=? AND target=? AND stamp>=? AND stamp<? "
            "ORDER BY stamp DESC, rowid DESC LIMIT ?",
            (bot, scene, target, max(lower, start - 1800), upper, limit),
        )
        return [json.loads(row[0]) for row in reversed(rows.fetchall())], start

    async def sent_private_texts(self, bot, prefix, lower, upper):
        return await self._run(self._read_sent_private_texts, str(bot), prefix, lower, upper)

    @staticmethod
    def _read_sent_private_texts(conn, bot, prefix, lower, upper):
        rows = conn.execute(
            "SELECT payload FROM context WHERE bot=? AND scene='private' AND stamp>=? AND stamp<=? "
            "AND instr(payload, ?) > 0 ORDER BY stamp DESC, rowid DESC",
            (bot, lower, upper, prefix),
        )
        texts = []
        for (payload,) in rows:
            event = json.loads(payload)
            if event.get("post_type") != "message_sent" or str(event.get("user_id")) != bot:
                continue
            text = event["message"][0]["data"]["text"]
            if text.startswith(prefix):
                texts.append(text)
        return tuple(dict.fromkeys(texts))

    async def forget_context(self, bot, scene, target, before):
        await self._run(lambda conn: conn.execute(
            "DELETE FROM context WHERE bot=? AND scene=? AND target=? AND stamp<=?",
            (str(bot), scene, str(target), before),
        ).close())

    async def read_handin(self, bot, user):
        return await self._run(self._read_handin, str(bot), str(user))

    @staticmethod
    def _read_handin(conn, bot, user):
        row = conn.execute("SELECT payload FROM pending_handin WHERE bot=? AND user=?", (bot, user)).fetchone()
        return json.loads(row[0]) if row else {}

    async def save_handin(self, bot, user, snapshot):
        await self._run(self._save_handin, str(bot), str(user), snapshot)

    @staticmethod
    def _save_handin(conn, bot, user, snapshot):
        if snapshot:
            conn.execute("INSERT OR REPLACE INTO pending_handin VALUES (?,?,?,?)",
                         (bot, user, int(time.time()), json.dumps(snapshot, ensure_ascii=False)))
        else:
            conn.execute("DELETE FROM pending_handin WHERE bot=? AND user=?", (bot, user))

    async def claim(self, bot, scope, kind, ref, stamp, *, replay=False, status="started", alias=""):
        return await self._run(self._claim, (str(bot), scope, kind, str(ref), stamp, status), replay, alias)

    @staticmethod
    def _claim(conn, row, replay, alias):
        stamp = row[4]
        if stamp < time.time() - RECOVERY_WINDOW_SECONDS:
            return False
        if replay:
            start = conn.execute("SELECT value FROM recovery_meta WHERE key='action_start'").fetchone()[0]
            if stamp < start:
                return False
        if alias:
            if not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            alias_row = (*row[:2], f"{row[2]}_alias", alias, *row[4:])
            if conn.execute(
                "SELECT 1 FROM recovery_actions WHERE bot=? AND scope=? AND kind=? AND ref=?", alias_row[:4]
            ).fetchone():
                return False
        cursor = conn.execute("INSERT OR IGNORE INTO recovery_actions VALUES (?,?,?,?,?,?)", row)
        if alias and cursor.rowcount:
            conn.execute("INSERT INTO recovery_actions VALUES (?,?,?,?,?,?)", alias_row)
        return bool(cursor.rowcount)

    async def complete(self, bot, scope, kind, ref):
        await self._run(lambda conn: conn.execute(
            "UPDATE recovery_actions SET status='done' WHERE bot=? AND scope=? AND kind=? AND ref=? AND status='started'",
            (str(bot), scope, kind, str(ref)),
        ).close())

    async def coverage(self, bot, scope):
        return await self._run(self._coverage, f"coverage:{bot}:{scope}")

    @staticmethod
    def _coverage(conn, key):
        return conn.execute(
            "SELECT value FROM recovery_meta WHERE key IN (?, 'action_start') ORDER BY value DESC LIMIT 1", (key,)
        ).fetchone()[0]

    async def read_scan(self, bot, scope):
        def read(conn):
            row = conn.execute(
                "SELECT cutoff,cursor FROM recovery_scans WHERE bot=? AND scope=?", (str(bot), scope)
            ).fetchone()
            return (row[0], json.loads(row[1])) if row else None
        return await self._run(read)

    async def save_scan(self, bot, scope, cutoff, cursor):
        await self._run(lambda conn: conn.execute(
            "INSERT INTO recovery_scans VALUES (?,?,?,?) "
            "ON CONFLICT(bot,scope) DO UPDATE SET cutoff=excluded.cutoff,cursor=excluded.cursor",
            (str(bot), scope, cutoff, json.dumps(cursor)),
        ).close())

    async def cover(self, bot, scope, stamp):
        def complete(conn):
            conn.execute(
                "INSERT INTO recovery_meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=max(value,excluded.value)",
                (f"coverage:{bot}:{scope}", stamp),
            )
            conn.execute("DELETE FROM recovery_scans WHERE bot=? AND scope=? AND cutoff<=?", (str(bot), scope, stamp))
        await self._run(complete)
