from __future__ import annotations

import asyncio
import html
import json
import re
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta
from http.cookies import SimpleCookie
from pathlib import Path
from zoneinfo import ZoneInfo

from cooper_bot.core.config import EDITOR_DUTY_CONFIG_PATH, STATE_DIR, TIMEZONE
from cooper_bot.modules.ai.message_context import is_self_message
from cooper_bot.modules.calendar.group_speech import GROUP_ID as LEGACY_MEDIA_GROUP_ID


_TZ = ZoneInfo(TIMEZONE)
_SLOTS = {"morning": (9, 0, "早安"), "evening": (22, 55, "晚安")}
_REMINDER_WINDOW = timedelta(minutes=30)
_WEEKDAY = re.compile(r"(?:周|星期)\s*([一二三四五六日天])")
_PARITY = re.compile(r"(?<![A-Za-z])[SD]+(?![A-Za-z])", re.I)
_GREETING_TITLE = re.compile(r"^\s*#(早安华中大|午安华中大|晚安华中大)#")


def _duty_markers(card: str) -> tuple[set[str], set[str]]:
    # 周几与 S/D 允许分开出现，只要同时出现在名片里即可。
    weekdays = {"日" if char == "天" else char for char in _WEEKDAY.findall(card)}
    parities = {char.upper() for token in _PARITY.findall(card) for char in token}
    return weekdays, parities


def editor_on_duty(card: str, day: date, odd_monday: date) -> bool:
    weekdays, parities = _duty_markers(card)
    if not weekdays or not parities:
        return False
    parity = "D" if ((day - odd_monday).days // 7) % 2 == 0 else "S"
    return "一二三四五六日"[day.weekday()] in weekdays and parity in parities


def _text(message) -> str:
    if isinstance(message, str):
        return html.unescape(re.sub(r"\[CQ:[^\]]*\]", "", message))
    if not isinstance(message, list):
        return ""
    return "\n".join(str(seg.get("data", {}).get("text", "")) for seg in message
                     if isinstance(seg, dict) and seg.get("type") == "text")


def greeting_kind(text: str) -> set[str]:
    # 按实际投稿/说说的栏目标签识别，午安是迟发的早安。
    title = _GREETING_TITLE.match(text)
    if not title:
        return set()
    return {"evening" if title[1] == "晚安华中大" else "morning"}


def greeting_day(stamp: int, slot: str) -> date:
    local = datetime.fromtimestamp(stamp, _TZ)
    # 10:00 前收到的晚安归前一晚，不能抵消当天 22:55 的值班提醒。
    return local.date() - timedelta(days=1) if slot == "evening" and local.hour < 10 else local.date()


def _data(response):
    if isinstance(response, dict) and response.get("status") == "ok" and response.get("retcode", 0) == 0:
        return response.get("data")
    return None


class EditorDutyService:
    def __init__(self, log, *, config_path=None, state_path=None, group_id=None, roster_group_id=None):
        self.log = log
        self.config_path = Path(config_path or EDITOR_DUTY_CONFIG_PATH)
        cfg = self._config()
        self.group_id = self._positive_id(cfg.get("group_id") if group_id is None else group_id)
        self.roster_group_id = self._positive_id(roster_group_id) or self.group_id
        self.publisher_id = self._positive_id(cfg.get("publisher_id"))
        state_name = f"{self.group_id}.json" if self.group_id and self.group_id != LEGACY_MEDIA_GROUP_ID else "state.json"
        self.state_path = Path(state_path or STATE_DIR / "editor_duty" / state_name)
        self._state = self._load_json(self.state_path, {"days": {}})
        if not isinstance(self._state.get("days"), dict):
            raise ValueError("invalid editor duty state")
        self._lock = asyncio.Lock()
        self._forwards = {}
        self._check_retries = {}
        self._announcement_retry_after = 0.0
        self._recovery_generation = 0
        self.submission_delivery = cfg.get("submission_delivery", "admin")

    @staticmethod
    def _load_json(path, default):
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return default
        if not isinstance(value, dict):
            raise ValueError("invalid editor duty JSON")
        return value

    def _config(self):
        return self._load_json(self.config_path, {})

    @staticmethod
    def _positive_id(value):
        raw = str(value or "")
        return int(raw) if raw.isascii() and raw.isdigit() and len(raw) <= 20 and int(raw) > 0 else 0

    def _day(self, day):
        return self._state["days"].setdefault(day.isoformat(), {})

    def _save(self):
        self._state["days"] = dict(sorted(self._state["days"].items())[-8:])
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self._state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        tmp.replace(self.state_path)

    async def _forward_kinds(self, api, evt):
        message = evt.get("message", [])
        ids = []
        if isinstance(message, list):
            ids = [str(seg.get("data", {}).get("id", "")) for seg in message
                   if isinstance(seg, dict) and seg.get("type") == "forward"]
        elif isinstance(message, str):
            ids = re.findall(r"\[CQ:forward,id=([^,\]]+)", message)
        kinds = set()
        complete = True
        for forward_id in ids[:5]:
            if not forward_id:
                complete = False
                continue
            if forward_id not in self._forwards:
                payload = _data(await api.call("get_forward_msg", {"message_id": forward_id}))
                nodes = payload.get("messages") if isinstance(payload, dict) else payload
                if not isinstance(nodes, list) or not nodes:
                    complete = False
                    continue
                result = set()
                node_complete = True
                pending = [(nodes, 0)]
                node_count = 0
                while pending:
                    batch, depth = pending.pop()
                    if depth > 3:
                        node_complete = False
                        continue
                    for node in batch:
                        node_count += 1
                        if node_count > 1000:
                            node_complete = False
                            pending.clear()
                            break
                        if not isinstance(node, dict):
                            node_complete = False
                            continue
                        content = node.get("content", node.get("message", []))
                        result.update(greeting_kind(_text(content)))
                        if isinstance(content, list):
                            for seg in content:
                                if not isinstance(seg, dict) or seg.get("type") != "forward":
                                    continue
                                nested = (seg.get("data") or {}).get("content")
                                if isinstance(nested, list) and nested:
                                    pending.append((nested, depth + 1))
                                else:
                                    node_complete = False
                if len(self._forwards) >= 500:
                    self._forwards.clear()
                if node_complete:
                    self._forwards[forward_id] = result
                else:
                    complete = False
                    continue
            kinds.update(self._forwards[forward_id])
        return kinds, complete and len(ids) <= 5

    async def _record(self, api, evt, day):
        kinds, complete = await self._forward_kinds(api, evt)
        uid = int(evt.get("user_id") or evt.get("sender", {}).get("user_id") or 0)
        stamp = int(evt.get("time") or 0)
        changed = False
        for slot in kinds:
            slot_day = greeting_day(stamp, slot)
            if slot_day not in (day, day - timedelta(days=1)):
                continue
            entry = self._day(slot_day)
            previous = entry.get(slot, {})
            if uid > 0 and (stamp, uid) > (previous.get("time", 0), previous.get("user_id", 0)):
                entry[slot] = {"user_id": uid, "time": stamp}
                changed = True
            if slot == "morning" and uid > 0 and uid != self.publisher_id:
                editor = entry.get("morning_editor", {})
                if (stamp, uid) > (editor.get("time", 0), editor.get("user_id", 0)):
                    entry["morning_editor"] = {"user_id": uid, "time": stamp}
                    changed = True
        if changed:
            self._save()
        return complete

    async def observe_event(self, api, evt):
        if (evt.get("post_type") != "message" or evt.get("message_type") != "group"
                or not self.group_id or not self.publisher_id
                or str(evt.get("group_id")) != str(self.group_id) or is_self_message(evt)
                or not self._config().get("enabled", False)):
            return
        stamp = self._positive_id(evt.get("time"))
        if not stamp:
            return
        day = datetime.fromtimestamp(stamp, _TZ).date()
        today = datetime.now(_TZ).date()
        if not today - timedelta(days=3) <= day <= today:
            return
        async with self._lock:
            await self._record(api, evt, day)

    async def _history(self, api, day):
        cursor = 0
        seen = set()
        for _ in range(20):
            params = {"group_id": self.group_id, "count": 100, "reverseOrder": True}
            if cursor:
                params["message_seq"] = cursor
            payload = _data(await api.call("get_group_msg_history", params))
            messages = payload.get("messages") if isinstance(payload, dict) else None
            if not isinstance(messages, list):
                return False
            if not messages:
                return True
            older = False
            complete = True
            for evt in sorted(messages, key=lambda row: int(row.get("time") or 0)):
                stamp = int(evt.get("time") or 0)
                if not stamp or (evt.get("group_id") is not None and self._positive_id(evt["group_id"]) != self.group_id):
                    return False
                event_day = datetime.fromtimestamp(stamp, _TZ).date()
                if event_day < day:
                    older = True
                elif event_day == day and not is_self_message(evt):
                    complete = await self._record(api, evt, day) and complete
            if not complete:
                return False
            if older:
                return True
            earliest = min(messages, key=lambda row: int(row.get("time") or 0))
            cursor = earliest.get("message_id") or earliest.get("message_seq")
            if not cursor or str(cursor) in seen:
                return False
            seen.add(str(cursor))
        return False

    @staticmethod
    def _fetch_qzone(cookie, day, slot, publisher_id):
        jar = SimpleCookie()
        jar.load(cookie)
        key = jar.get("p_skey") or jar.get("skey")
        if key is None or not key.value:
            return None
        token = 5381
        for char in key.value:
            token += (token << 5) + ord(char)
        params = {"uin": publisher_id, "ftype": 0, "sort": 0, "pos": 0, "num": 20,
                  "replynum": 0, "g_tk": token & 0x7fffffff, "format": "json"}
        url = "https://user.qzone.qq.com/proxy/domain/taotao.qq.com/cgi-bin/"
        headers = {
            "Cookie": cookie, "Referer": f"https://user.qzone.qq.com/{publisher_id}",
            "User-Agent": "Mozilla/5.0",
        }

        def fetch(action, query):
            req = urllib.request.Request(url + action + "?" + urllib.parse.urlencode(query), headers=headers)
            with urllib.request.urlopen(req, timeout=12) as response:
                raw = response.read(2 * 1024 * 1024).decode("utf-8").strip()
            if not raw.startswith("{"):
                start, end = raw.find("("), raw.rfind(")")
                raw = raw[start + 1:end] if start >= 0 and end > start else ""
            return json.loads(raw)

        payload = fetch("emotion_cgi_msglist_v6", params)
        if payload.get("code") != 0:
            return None
        items = payload.get("msglist")
        if items is None and payload.get("total") == 0:
            return False
        if not isinstance(items, list):
            return None
        older = False
        for item in items:
            stamp = int(item.get("created_time") or 0)
            if not stamp:
                return None
            item_day = datetime.fromtimestamp(stamp, _TZ).date()
            older |= item_day < day
            if greeting_day(stamp, slot) == day and slot in greeting_kind(str(item.get("content") or "")):
                if item.get("has_more_con"):
                    if not item.get("tid"):
                        return None
                    detail = fetch("emotion_cgi_msgdetail_v6", {
                        "uin": publisher_id, "tid": item["tid"], "not_trunc_con": 1,
                        "g_tk": token & 0x7fffffff, "format": "json",
                    })
                    if (detail.get("code") != 0 or detail.get("tid") != item["tid"]
                            or not isinstance(detail.get("content"), str)):
                        return None
                    if slot not in greeting_kind(detail["content"]):
                        continue
                return True
        return False if older or len(items) < 20 else None

    async def _published(self, api, day, slot):
        try:
            payload = _data(await api.call("get_cookies", {"domain": "qzone.qq.com"}))
            cookie = payload.get("cookies") if isinstance(payload, dict) else None
            if not cookie:
                return None
            return await asyncio.to_thread(self._fetch_qzone, cookie, day, slot, self.publisher_id)
        except Exception:
            return None

    async def editors_on_duty(self, api, day, *, slot=None, cfg=None):
        if cfg is None:
            cfg = self._config()
        members = _data(await api.get_group_member_list(self.group_id))
        if not isinstance(members, list):
            return None
        excluded = {int(uid) for uid in cfg.get("excluded_editor_ids", [])}
        overrides = cfg.get("editor_overrides", {})
        override = self._positive_id(overrides.get(day.isoformat())) if isinstance(overrides, dict) else 0
        if override and override not in excluded:
            present = any(self._positive_id(member.get("user_id")) == override for member in members)
            return {override} if present else set()
        entry = self._state["days"].get(day.isoformat(), {})
        substitute = None
        if slot in (None, "evening"):
            substitute = entry.get("morning_editor", entry.get("morning", {})).get("user_id")
        member_cards = {uid: str(member.get("card") or "") for member in members if isinstance(member, dict)
                        and (uid := self._positive_id(member.get("user_id"))) and uid not in excluded}
        if substitute and substitute not in excluded and substitute != self.publisher_id:
            return {substitute} if substitute in member_cards else set()
        configured_cards = cfg.get("editor_schedule_cards")
        roster_cards = {self._positive_id(uid): card for uid, card in configured_cards.items()
                        if isinstance(card, str) and all(_duty_markers(card))} if isinstance(configured_cards, dict) else {}
        if self.roster_group_id != self.group_id:
            roster = _data(await api.get_group_member_list(self.roster_group_id))
            if not isinstance(roster, list):
                return None
            roster_cards.update((self._positive_id(member.get("user_id")), card) for member in roster
                                if isinstance(member, dict) and all(_duty_markers(card := str(member.get("card") or ""))))
        odd_monday = date.fromisoformat(cfg["odd_week_monday"])
        return {uid for uid, card in member_cards.items()
                if editor_on_duty(card if all(_duty_markers(card)) else roster_cards.get(uid, card), day, odd_monday)}

    def _weekly_editor(self, platform, day):
        path = self.config_path.with_name(f"{platform}_duty_roster.json")
        roster = json.loads(path.read_text(encoding="utf-8-sig"))
        anchor = date.fromisoformat(roster["anchor_monday"])
        rotation = roster["rotation"]
        start = [editor["name"] for editor in rotation].index(roster["anchor_editor"])
        ids = [self._positive_id(editor["qq"]) for editor in rotation]
        if anchor.weekday() != 0 or 0 in ids or len(set(ids)) != len(ids):
            raise ValueError("invalid weekly editor roster")
        weeks = (day - anchor).days // 7
        return ids[(start + weeks) % len(ids)]

    async def announce_today(self, api, now):
        now = now.astimezone(_TZ)
        scheduled = now.replace(hour=8, minute=0, second=0, microsecond=0)
        if not scheduled <= now < scheduled + _REMINDER_WINDOW:
            return
        cfg = self._config()
        if (not cfg.get("enabled", False) or cfg.get("daily_editor_announcement") is not True
                or not self.group_id or self.group_id != self._positive_id(cfg.get("group_id"))):
            return
        async with self._lock:
            day = now.date()
            entry = self._state["days"].get(day.isoformat(), {})
            if entry.get("daily_announcement") or now.timestamp() < self._announcement_retry_after:
                return
            self._announcement_retry_after = now.timestamp() + 60
            try:
                xiaohongshu = self._weekly_editor("xiaohongshu", day)
                wechat = self._weekly_editor("wechat", day)
            except (KeyError, OSError, TypeError, ValueError) as exc:
                self.log.warning(f"早八编辑提醒名单读取失败：{type(exc).__name__}")
                return
            qq = await self.editors_on_duty(api, day, slot="morning", cfg=cfg)
            if qq is None:
                return
            qq_mentions = " ".join(f"[CQ:at,qq={uid}]" for uid in sorted(qq))
            message = "\n".join((
                f"今日QQ编辑{qq_mentions or '：暂无排班'}",
                f"今日小红书编辑[CQ:at,qq={xiaohongshu}]",
                f"今日微信编辑[CQ:at,qq={wechat}]",
            ))
            entry = self._day(day)
            entry["daily_announcement"] = "sending"
            try:
                self._save()
            except OSError:
                entry.pop("daily_announcement")
                raise
            response = await api.send_group_msg(self.group_id, message)
            entry["daily_announcement"] = "sent" if _data(response) is not None else "uncertain"
            self._save()

    async def check_once(self, api, now):
        cfg = self._config()
        if not cfg.get("enabled", False) or not self.group_id or not self.publisher_id:
            return
        now = now.astimezone(_TZ)
        slots = []
        for slot, (hour, minute, _) in _SLOTS.items():
            scheduled = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
            if scheduled <= now < scheduled + _REMINDER_WINDOW:
                slots.append(slot)
        if not slots:
            return
        async with self._lock:
            day = now.date()
            entry = self._day(day)
            for slot in slots:
                checks = entry.setdefault("checks", {})
                if slot in checks and checks[slot] != "unknown":
                    continue
                retry_key = (day.isoformat(), slot)
                attempts, retry_after = self._check_retries.get(retry_key, (0, 0))
                if now.timestamp() < retry_after:
                    continue
                self._check_retries = {key: value for key, value in self._check_retries.items() if key[0] == day.isoformat()}
                self._check_retries[retry_key] = (attempts + 1, now.timestamp() + min(60, 10 * (attempts + 1)))
                history_ok = await self._history(api, day)
                if entry.get(slot):
                    checks[slot] = "detected_in_group"
                    self._save()
                    continue
                published = await self._published(api, day, slot)
                if published is True:
                    checks[slot] = "detected_in_qzone"
                    self._save()
                    continue
                if not history_ok:
                    checks[slot] = "unknown"
                    self._save()
                    qzone_result = "未检测到对应栏目" if published is False else "读取未确认"
                    self.log.warning(f"编辑值班检查未完成：群历史读取或转发解析不完整；空间{qzone_result}（尝试 {attempts + 1}）")
                    continue
                if published is None and cfg.get("qzone_unavailable_policy") != "group_only":
                    checks[slot] = "unknown"
                    self._save()
                    self.log.warning(f"编辑值班检查未完成：空间读取未确认，群内未检测到对应稿件（尝试 {attempts + 1}）")
                    continue
                if published is None:
                    self.log.warning("编辑值班检查：空间暂不可读，本次按群内稿件判断")
                ids = await self.editors_on_duty(api, day, slot=slot, cfg=cfg)
                if ids is None:
                    checks[slot] = "unknown"
                    self._save()
                    self.log.warning("编辑值班检查未完成：群成员读取失败")
                    continue
                if not ids:
                    checks[slot] = "no_editor"
                    self._save()
                    self.log.warning("编辑值班检查未完成：未找到当天编辑群名片")
                    continue
                checks[slot] = "sending"
                self._save()
                mentions = " ".join(f"[CQ:at,qq={uid}]" for uid in sorted(ids))
                response = await api.send_group_msg(self.group_id, f"未检测到{_SLOTS[slot][2]}，请{mentions}注意值班")
                checks[slot] = "sent" if _data(response) is not None else "uncertain"
                self._save()

    async def recover_today(self, api, now):
        if not self.group_id or not self.publisher_id or not self._config().get("enabled", False):
            return True
        async with self._lock:
            return await self._history(api, now.astimezone(_TZ).date())

    def request_recovery(self):
        self._recovery_generation += 1

    async def scheduler_loop(self, api):
        recovered = None
        recover_after = 0.0
        while True:
            try:
                now = datetime.now(_TZ)
                await self.announce_today(api, now)
                target = (now.date(), self._recovery_generation)
                if recovered != target and now.timestamp() >= recover_after:
                    recover_after = now.timestamp() + 60
                    if await self.recover_today(api, now):
                        recovered = target
                await self.check_once(api, datetime.now(_TZ))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.log.warning(f"编辑值班检查异常：{type(exc).__name__}")
            await asyncio.sleep(1)
