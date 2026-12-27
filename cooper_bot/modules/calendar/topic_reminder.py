from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo

import aiohttp

from cooper_bot.core import config
from cooper_bot.modules.ai.feishu_secrets import load_feishu_credentials
from cooper_bot.modules.ai.message_context import positive_id


TZ = ZoneInfo("Asia/Shanghai")
FIELDS = ["负责人", "参与人", "完成状态", "立项日期", "结项日期"]
_PENDING_REVIEW = "已送审待发布"
_TOPIC_TITLE = "选题名称"
_NOT_STARTED = "⚠️ 当月尚未立项成员："
_NOT_COMPLETED = "⏳ 本月尚未完成选题成员："


def _people(value):
    if value is None:
        return set()
    if not isinstance(value, list) or any(not isinstance(p, dict) or not p.get("name") for p in value):
        raise ValueError("invalid topic people")
    return {p["name"].strip() for p in value}


def _stamp(value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("invalid topic date")
    return datetime.fromtimestamp(value / 1000, TZ)


def render_reports(records, now, members, ministers, minister_labels=None):
    now = now.astimezone(TZ)
    labels = minister_labels if isinstance(minister_labels, dict) else {}
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    recent_start = (now - timedelta(days=2)).replace(hour=0, minute=0, second=0, microsecond=0)
    established, completed, undated = set(), set(), set()
    counts = dict.fromkeys(ministers, 0)
    completed_count = in_progress_count = 0
    for record in records:
        fields = record["fields"]
        owners = (_people(fields.get("负责人")) | _people(fields.get("参与人"))) & set(members)
        project_date, close_date = _stamp(fields.get("立项日期")), _stamp(fields.get("结项日期"))
        if project_date is not None and month_start <= project_date <= now:
            established.update(owners)
        status = fields.get("完成状态")
        if status in (_PENDING_REVIEW, "已发布"):
            completed_count += 1
            if close_date is not None and month_start <= close_date <= now:
                completed.update(owners)
            elif close_date is None and now.day >= 15:
                undated.update(owners)
        elif status == "进行中":
            in_progress_count += 1
        if owners and project_date is None:
            undated.update(owners)
        created = _stamp(record.get("created_time"))
        creator = record.get("created_by")
        if created is None or not isinstance(creator, dict) or not creator.get("name"):
            raise ValueError("missing topic creation metadata")
        if recent_start <= created <= now and creator["name"].strip() in counts:
            counts[creator["name"].strip()] += 1

    lines = ["📢 【喻家山下·每日选题进度播报】",
             f"🗓️ 日期：{now.year}年{now.month}月{now.day}日",
             _NOT_STARTED + ("、".join(n for n in members if n not in established) or "无")]
    if now.day >= 15:
        lines.append(_NOT_COMPLETED + ("、".join(n for n in members if n not in completed) or "无"))
    if undated:
        lines.append("⚠️ 部分选题缺少立项日期或已完成但缺少结项日期，未计入对应统计："
                     + "、".join(n for n in members if n in undated))
    lines.append("💡 请各位成员关注选题进度，合理安排时间，确保按时推进。")
    minister_text = ("📊 【部长选题创建统计】\n"
                     f"🗓️ {recent_start:%Y年%m月%d日}—{now:%Y年%m月%d日 %H:%M}（北京时间）\n"
                     + "\n".join(f"{labels.get(name, name)}：{count}篇" for name, count in counts.items())
                     + "\n💪 各位部长继续加油，保持选题产出节奏！")
    totals_text = f"山下已累计完成选题{completed_count}个，进行中{in_progress_count}个"
    return ["\n".join(lines), minister_text, totals_text]


def _mention_pending_members(message, member_qq):
    if not isinstance(member_qq, dict) or not member_qq:
        return message
    lines = message.split("\n")
    for i, line in enumerate(lines):
        if not line.startswith((_NOT_STARTED, _NOT_COMPLETED)):
            continue
        label, colon, names = line.partition("：")
        if names == "无":
            continue
        people = []
        for name in names.split("、"):
            uid = member_qq.get(name)
            if type(uid) is int and uid > 0:
                name = f"[CQ:at,qq={uid}]"
            people.append(name)
        lines[i] = label + colon + "、".join(people)
    return "\n".join(lines)


def _review_recipients(cfg):
    roles = cfg.get("review_reminder_qq")
    if cfg.get("admin_only") is not False or not isinstance(roles, dict):
        return None
    recipients = roles.get("scheduler"), roles.get("table_editor")
    if all(type(qq) is int and qq > 0 for qq in recipients):
        return recipients
    return None


def _previous_pending_review(state, source):
    delivery_key = f"group:{source[0]}:0"
    for day_key in sorted(state, reverse=True):
        day = state[day_key]
        review = day.get("review")
        if review is None:
            continue
        if review["source"] != source:
            break
        if review["new_count"] and day["deliveries"].get(delivery_key) not in {"sending", "sent", "uncertain"}:
            continue
        return set(review["pending_ids"])
    return None


def _review_snapshot(records, source, previous):
    pending = {record["record_id"]: record["fields"].get(_TOPIC_TITLE) for record in records
               if record["fields"].get("完成状态") == _PENDING_REVIEW}
    new_ids = [] if previous is None else [record_id for record_id in pending if record_id not in previous]
    titles = []
    for record_id in new_ids[:10]:
        title = pending[record_id]
        if isinstance(title, list):
            title = "".join(part["text"] for part in title
                            if isinstance(part, dict) and isinstance(part.get("text"), str))
        title = " ".join(title.split()) if isinstance(title, str) else ""
        titles.append((title[:77] + "…" if len(title) > 78 else title) or "（未填写选题名称）")
    return {"source": source, "pending_ids": sorted(pending), "new_count": len(new_ids), "titles": titles}


def _render_review_alert(review, recipients):
    scheduler, table_editor = recipients
    lines = [
        f"📝 新增{review['new_count']}条「{_PENDING_REVIEW}」选题",
        f"[CQ:at,qq={scheduler}] 请安排发布档期" if scheduler else "请档期负责人安排发布档期",
        f"[CQ:at,qq={table_editor}] 请更新表格状态" if table_editor else "请选题表编辑更新表格状态",
    ]
    for title in review["titles"]:
        safe_title = title.replace("&", "&amp;").replace("[", "&#91;").replace("]", "&#93;")
        lines.append(f"· {safe_title}")
    if review["new_count"] > len(review["titles"]):
        lines.append(f"另有{review['new_count'] - len(review['titles'])}条，详见选题表")
    return "\n\n" + "\n".join(lines)


class TopicReminderService:
    def __init__(self, log, *, config_path=None, state_path=None, replica_group_id=None):
        self.log = log
        self.replica_group_id = replica_group_id
        self.config_path = Path(config_path or config.PRIVATE_CONFIG_DIR / "calendar" / "topic_reminder_config.json")
        self.state_path = Path(state_path or config.STATE_DIR / "topic_reminder" / "state.json")
        self._lock = asyncio.Lock()

    @staticmethod
    def _load(path):
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        if not isinstance(value, dict):
            raise ValueError("invalid topic reminder JSON")
        return value

    def _save(self, state):
        state = dict(sorted(state.items())[-31:])
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        tmp.replace(self.state_path)

    @staticmethod
    async def _request(session, path, body, token=None):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        async with session.post("https://open.feishu.cn/open-apis/" + path,
                                json=body, headers=headers, allow_redirects=False) as response:
            response.raise_for_status()
            payload = await response.json()
        if not isinstance(payload, dict) or payload.get("code") != 0:
            raise RuntimeError("feishu topic request failed")
        return payload

    async def fetch_records(self, cfg):
        app, table = cfg.get("app_token", ""), cfg.get("table_id", "")
        if not all(isinstance(v, str) and re.fullmatch(r"[A-Za-z0-9]+", v) for v in (app, table)):
            raise ValueError("invalid topic table configuration")
        credentials = load_feishu_credentials(config.FEISHU_CREDENTIALS_PATH)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
            auth = await self._request(session, "auth/v3/tenant_access_token/internal", {
                "app_id": credentials["APP_ID"], "app_secret": credentials["APP_SECRET"]})
            token = auth.get("tenant_access_token")
            if not isinstance(token, str) or not token:
                raise RuntimeError("missing feishu topic access token")
            records, pages = {}, set()
            field_names = [*FIELDS, _TOPIC_TITLE] if _review_recipients(cfg) else FIELDS
            page_token = None
            while True:
                path = f"bitable/v1/apps/{app}/tables/{table}/records/search?page_size=500"
                if page_token:
                    path += "&page_token=" + quote(page_token, safe="")
                payload = await self._request(session, path, {
                    "field_names": field_names, "automatic_fields": True}, token)
                data = payload.get("data")
                if not isinstance(data, dict) or not isinstance(data.get("items"), list):
                    raise ValueError("invalid topic records response")
                for record in data["items"]:
                    if (not isinstance(record, dict) or not isinstance(record.get("record_id"), str)
                            or not isinstance(record.get("fields"), dict)):
                        raise ValueError("invalid topic record")
                    records[record["record_id"]] = record
                if data.get("has_more") is False:
                    return list(records.values())
                page_token = data.get("page_token")
                if data.get("has_more") is not True or not isinstance(page_token, str) or not page_token or page_token in pages:
                    raise ValueError("incomplete topic pagination")
                pages.add(page_token)

    async def _read_records(self, cfg):
        async with asyncio.timeout(180):
            return await self.fetch_records(cfg)

    async def generate(self, cfg, now, *, records=None):
        rosters = []
        for key in ("members", "ministers"):
            names = cfg.get(key)
            if not isinstance(names, list) or not names or any(not isinstance(n, str) or not n.strip() for n in names):
                raise ValueError("invalid topic roster")
            rosters.append(list(dict.fromkeys(n.strip() for n in names)))
        raw_labels = cfg.get("minister_labels")
        labels = {key.strip(): value.strip() for key, value in raw_labels.items()
                  if isinstance(key, str) and isinstance(value, str) and key.strip() and value.strip()} \
            if isinstance(raw_labels, dict) else {}
        if records is None:
            records = await self._read_records(cfg)
        return render_reports(records, now, *rosters, minister_labels=labels)

    async def _group_mentions(self, api, group_id, member_qq, reviewers):
        try:
            response = await api.get_group_member_list(group_id)
            rows = response.get("data") if isinstance(response, dict) and response.get("status") == "ok" else None
        except Exception:
            rows = None
        present = {positive_id(row.get("user_id")) for row in rows if isinstance(row, dict)} if isinstance(rows, list) else set()
        if not present:
            # 群成员列表取不到（典型场景：NapCat 刚重启还没缓存）时退回配置，别让整批 @ 悄悄掉光
            mapped = {name: uid for name, uid in member_qq.items() if positive_id(uid)} if isinstance(member_qq, dict) else {}
            return mapped, tuple(reviewers) if reviewers else None
        mapped = {name: uid for name, uid in member_qq.items() if positive_id(uid) in present} if isinstance(member_qq, dict) else {}
        filtered = tuple(uid if uid in present else None for uid in reviewers) if reviewers else None
        return mapped, filtered

    async def check_once(self, api, now):
        now = now.astimezone(TZ)
        async with self._lock:
            cfg = self._load(self.config_path)
            if cfg.get("enabled") is not True or (now.hour, now.minute) < (22, 50):
                return
            if self.replica_group_id is not None:
                if cfg.get("admin_only") is not False:
                    return
                cfg["group_id"] = self.replica_group_id
            if cfg.get("admin_only", True) is True:
                targets = [("private", uid) for uid in sorted(config.ADMIN_USERS) if uid > 0]
            elif cfg.get("admin_only") is False and type(cfg.get("group_id")) is int and cfg["group_id"] > 0:
                targets = [("group", cfg["group_id"])]
            else:
                raise ValueError("invalid topic reminder target")
            if not targets:
                raise ValueError("missing topic reminder admins")
            state = self._load(self.state_path)
            day_key = now.date().isoformat()
            day = state.get(day_key)
            recipients = _review_recipients(cfg)
            source = [cfg["group_id"], cfg.get("app_token"), cfg.get("table_id")] if recipients else None
            if day is None or (recipients and "review" not in day):
                records = await self._read_records(cfg) if recipients else None
                previous = None
                if day is None:
                    day = {"messages": await self.generate(cfg, now, records=records), "deliveries": {}}
                    if recipients:
                        previous = _previous_pending_review(state, source)
                if recipients:
                    day["review"] = _review_snapshot(records, source, previous)
                state[day_key] = day
                self._save(state)
            for scene, target in targets:
                for part, message in enumerate(day["messages"]):
                    key = f"{scene}:{target}:{part}"
                    if day["deliveries"].get(key) in {"sending", "sent", "uncertain"}:
                        continue
                    day["deliveries"][key] = "sending"
                    self._save(state)
                    try:
                        if scene == "private":
                            result = await api.send_private_msg(target, message)
                        else:
                            if part == 0:
                                review = day.get("review")
                                show_review = bool(recipients and review and review["source"] == source and review["new_count"])
                                member_qq, reviewers = cfg.get("member_qq"), recipients
                                if (self.replica_group_id is not None or cfg.get("verify_mentions_in_group") is True) and (
                                    now.day >= 16 or show_review
                                ):
                                    member_qq, reviewers = await self._group_mentions(api, target, member_qq, recipients)
                                if now.day >= 16:
                                    message = _mention_pending_members(message, member_qq)
                                if show_review:
                                    message += _render_review_alert(review, reviewers)
                            result = await api.send_group_msg(target, message)
                    except Exception:
                        day["deliveries"][key] = "uncertain"
                        self._save(state)
                        raise
                    if (isinstance(result, dict) and result.get("status") == "ok" and result.get("retcode") == 0
                            and isinstance(result.get("data"), dict) and result["data"].get("message_id")):
                        status = "sent"
                    elif (isinstance(result, dict) and result.get("status") == "failed"
                          and type(result.get("retcode")) is int and result["retcode"] != 0):
                        status = "failed"
                    else:
                        status = "uncertain"
                    day["deliveries"][key] = status
                    self._save(state)
                    if status != "sent":
                        self.log.warning("选题提醒：消息发送未确认，请检查发送状态")
                        return

    async def scheduler_loop(self, api):
        self.log.info("选题提醒定时任务已启动：每日北京时间22:50，按本地配置选择接收目标")
        while True:
            delay = 30
            try:
                await self.check_once(api, datetime.now(TZ))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.log.warning(f"选题提醒暂未完成：{type(exc).__name__}")
                delay = 300
            await asyncio.sleep(delay)
