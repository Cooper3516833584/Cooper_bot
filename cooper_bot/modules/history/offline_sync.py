"""Opt-in recovery when QQ history holds items absent from the WS replay."""
from __future__ import annotations

import asyncio
import re
import time
from dataclasses import asdict, dataclass

from cooper_bot.core.router import get_text
from cooper_bot.modules.ai.message_context import message_id, positive_id
from cooper_bot.modules.history.event_recovery import replay_mode
from cooper_bot.modules.history.historysvc import HistoryCursor
from cooper_bot.modules.history.recovery_store import RECOVERY_WINDOW_SECONDS


@dataclass(frozen=True)
class RecoveryRound:
    complete: bool
    continuing: bool = False

    def __bool__(self):
        return self.complete


def configured_ids(value):
    return sorted({uid for item in re.split(r"[,\s]+", value) if (uid := positive_id(item))})


async def _data(api, action, params):
    response = await api.call(action, params, timeout=8.0)
    if (isinstance(response, dict) and response.get("status") == "ok"
            and type(response.get("retcode")) is int and response["retcode"] == 0):
        return response.get("data")
    return None


async def group_files(api, bot, group, lower, upper):
    folders = [""]
    seen = {""}
    rows = []
    while folders and len(seen) <= 20:
        folder = folders.pop(0)
        params = {"group_id": group}
        if folder:
            params["folder_id"] = folder
        data = await _data(api, "get_group_files_by_folder" if folder else "get_group_root_files", params)
        if not isinstance(data, dict) or not isinstance(data.get("files"), list) or not isinstance(data.get("folders"), list):
            return rows, False
        for item in data["files"][:2000]:
            if not isinstance(item, dict) or (item.get("group_id") is not None and positive_id(item["group_id"]) != group):
                continue
            stamp, uploader = positive_id(item.get("upload_time")), positive_id(item.get("uploader"))
            file_id, name = item.get("file_id"), item.get("file_name")
            if (stamp and lower <= stamp < upper and uploader and uploader != bot and
                    isinstance(file_id, str) and file_id and isinstance(name, str) and name):
                rows.append({"post_type": "notice", "notice_type": "group_upload", "self_id": bot,
                             "group_id": group, "user_id": uploader, "time": stamp,
                             "file": {"id": file_id, "name": name, "busid": item.get("busid"),
                                      "size": item.get("size") or item.get("file_size")}})
        if len(data["files"]) > 2000:
            return rows, False
        for item in data["folders"]:
            folder_id = item.get("folder_id") if isinstance(item, dict) else None
            if isinstance(folder_id, str) and folder_id and folder_id not in seen:
                seen.add(folder_id)
                folders.append(folder_id)
                if len(seen) > 20:
                    return rows, False
    return rows, not folders


def _history_order(event):
    return event["time"], positive_id(event.get("message_seq")) or 0


async def _route_rows(rows, upper, route, log):
    complete = True
    for event in sorted(rows, key=_history_order):
        try:
            if await route(event, upper) is False:
                complete = False
        except Exception as exc:
            log.warning(f"QQ 离线事件未分发: {type(exc).__name__}")
            complete = False
    return complete


async def _recover_messages(api, history, bot, scene, target, upper, route, log):
    scope = f"{scene}:{target}"
    coverage = await history.store.coverage(bot, scope)
    if coverage >= upper:
        return RecoveryRound(True)
    lower = max(upper - RECOVERY_WINDOW_SECONDS, coverage - 120)
    saved = await history.store.read_scan(bot, scope)
    window_upper, resume = upper, None
    if saved and max(lower, coverage) < saved[0] <= upper:
        window_upper, cursor = saved
        resume = HistoryCursor(**cursor)
    pending = {}
    invalid_payload = False

    async def collect(page):
        nonlocal invalid_payload
        for row in page:
            if row.get("post_type") != "message":
                continue
            ref = message_id(row.get("message_id"))
            try:
                mode = replay_mode(row, get_text(row))
            except (AttributeError, TypeError, ValueError):
                invalid_payload = True
                continue
            if ref and mode:
                if scene == "private":
                    row = dict(row, sub_type="friend")
                pending.setdefault(ref, row)

    history_ok = False
    continuation = None
    try:
        result = await asyncio.wait_for(
            history.fetch(api, scene=scene, target_id=target, lower=lower, upper=window_upper, bot_id=bot,
                          on_page=collect, max_pages=20, allow_partial_pages=True, resume=resume),
            timeout=20,
        )
        history_ok = result.complete and (result.floor is None or result.floor <= lower)
        continuation = result.continuation
    except Exception as exc:
        log.warning(f"QQ 离线历史补查中断: {type(exc).__name__}")

    # Validated earlier pages remain useful even when a later page cannot be read.
    routed = await _route_rows(pending.values(), window_upper, route, log)
    if routed and not invalid_payload:
        if history_ok:
            await history.store.cover(bot, scope, window_upper)
            if pending:
                log.info(f"QQ 离线历史补查 scene={scene} candidates={len(pending)} complete=True")
            return RecoveryRound(window_upper == upper, continuing=window_upper < upper)
        if continuation is not None and (
            resume is None or continuation.stamp < resume.stamp
            or (continuation.stamp == resume.stamp and 0 < continuation.seq < resume.seq)
        ):
            await history.store.save_scan(bot, scope, window_upper, asdict(continuation))
            log.info(f"QQ 离线历史续查 scene={scene} candidates={len(pending)}")
            return RecoveryRound(False, continuing=True)
    log.info(f"QQ 离线历史补查 scene={scene} candidates={len(pending)} complete=False")
    return RecoveryRound(False)


async def _recover_group_files(api, store, bot, group, upper, route, log):
    scope = f"files:group:{group}"
    coverage = await store.coverage(bot, scope)
    if coverage >= upper:
        return True
    lower = max(upper - RECOVERY_WINDOW_SECONDS, coverage - 120)
    try:
        rows, files_ok = await asyncio.wait_for(group_files(api, bot, group, lower, upper), timeout=20)
        routed = await _route_rows(rows, upper, route, log)
        if files_ok and routed:
            await store.cover(bot, scope, upper)
            return True
    except Exception as exc:
        log.warning(f"QQ 群文件补查失败: {type(exc).__name__}")
    return False


async def recover_scopes(api, history, groups, peers, route, log, *, upper=None):
    upper = int(time.time()) if upper is None else upper
    login = await _data(api, "get_login_info", {})
    bot = positive_id(login.get("user_id")) if isinstance(login, dict) else None
    if not bot:
        return RecoveryRound(False)
    complete = True
    continuing = False
    if peers:
        friends = await _data(api, "get_friend_list", {})
        if isinstance(friends, list):
            friend_ids = {positive_id(row.get("user_id")) for row in friends if isinstance(row, dict)}
            configured = len(peers)
            peers = [peer for peer in peers if peer in friend_ids]
            if len(peers) != configured:
                log.warning(f"QQ 私聊补查跳过非好友会话 count={configured - len(peers)}")
        else:
            log.warning("QQ 私聊补查暂缓：无法验证好友列表")
            complete, peers = False, []
    for scene, targets in (("group", groups), ("private", peers)):
        for target in targets:
            history_result = await _recover_messages(api, history, bot, scene, target, upper, route, log)
            complete = complete and history_result.complete
            continuing = continuing or history_result.continuing
            if scene == "group":
                files_ok = await _recover_group_files(api, history.store, bot, target, upper, route, log)
                complete = complete and files_ok
    return RecoveryRound(complete, continuing)
