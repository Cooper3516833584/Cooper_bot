"""Opt-in recovery when QQ history holds items absent from the WS replay."""
from __future__ import annotations

import asyncio
import re
import time

from cooper_bot.core.router import get_text
from cooper_bot.modules.ai.message_context import positive_id
from cooper_bot.modules.history.event_recovery import replay_mode
from cooper_bot.modules.history.recovery_store import RECOVERY_WINDOW_SECONDS


def configured_ids(value):
    return sorted({uid for item in re.split(r"[,\s]+", value) if (uid := positive_id(item))})


async def _data(api, action, params):
    response = await api.call(action, params, timeout=8.0)
    if isinstance(response, dict) and response.get("status") == "ok" and response.get("retcode") == 0:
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


async def recover_scopes(api, history, groups, peers, route, log):
    login = await _data(api, "get_login_info", {})
    bot = positive_id(login.get("user_id")) if isinstance(login, dict) else None
    if not bot:
        return False
    upper = int(time.time())
    complete = True
    if peers:
        friends = await _data(api, "get_friend_list", {})
        if isinstance(friends, list):
            friend_ids = {positive_id(row.get("user_id")) for row in friends if isinstance(row, dict)}
            peers = [peer for peer in peers if peer in friend_ids]
        else:
            complete, peers = False, []
    for scene, targets in (("group", groups), ("private", peers)):
        for target in targets:
            scope = f"{scene}:{target}"
            coverage = await history.store.coverage(bot, scope)
            lower = max(upper - RECOVERY_WINDOW_SECONDS, coverage - 120)
            pending = []

            async def collect(page):
                pending.extend(row for row in page if row.get("post_type") == "message"
                               and replay_mode(row, get_text(row)))

            try:
                result = await asyncio.wait_for(
                    history.fetch(api, scene=scene, target_id=target, lower=lower, upper=upper,
                                  bot_id=bot, on_page=collect, max_pages=20), timeout=20)
                history_ok = result.complete and (result.floor is None or result.floor <= lower)
                if history_ok:
                    for event in sorted(pending, key=lambda item: item["time"]):
                        if scene == "private":
                            event["sub_type"] = "friend"
                        await route(event, upper)
                    await history.store.cover(bot, scope, upper)
                complete = complete and history_ok
            except (OSError, TimeoutError) as exc:
                log.warning(f"QQ 离线历史补查失败: {type(exc).__name__}")
                complete = False
            if scene == "group":
                file_scope = f"files:{scope}"
                lower = max(upper - RECOVERY_WINDOW_SECONDS, await history.store.coverage(bot, file_scope) - 120)
                try:
                    rows, files_ok = await asyncio.wait_for(group_files(api, bot, target, lower, upper), timeout=20)
                    for event in sorted(rows, key=lambda item: item["time"]):
                        await route(event, upper)
                    if files_ok:
                        await history.store.cover(bot, file_scope, upper)
                    complete = complete and files_ok
                except (OSError, TimeoutError) as exc:
                    log.warning(f"QQ 群文件补查失败: {type(exc).__name__}")
                    complete = False
    return complete
