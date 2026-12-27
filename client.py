# client.py
import os
import asyncio
import json
import time
from datetime import datetime

import websockets
from copy import deepcopy
from typing import Dict, Set

from cooper_bot.core.logger import Logger
from cooper_bot.core import config as core_config
from cooper_bot.core.config import (
    WS_URI,
    HTTP_BASE,
    HTTP_TOKEN,
    CLIENT_LOCK_PATH,
    LOG_DIR,
    STATE_DIR,
    PERM_DB_PATH,
    PRIVATE_CONFIG_DIR,
    AUTO_APPROVE_FRIEND_REQUEST,
    AUTO_APPROVE_FRIEND_REMARK,
    QQ_RECOVERY_GROUP_IDS,
    QQ_RECOVERY_PRIVATE_IDS,
    MANUSCRIPT_REVIEW_EXTRA_GROUP_IDS,
    EDITORIAL_WORKFLOW_EXTRA_GROUP_IDS,
)
from cooper_bot.core.router import build_ctx, get_text
from cooper_bot.core.onebot import OneBotAPI
from cooper_bot.modules.files.filesvc import FileService
from cooper_bot.modules.files.material_schedule import material_window
from cooper_bot.modules.files.upload_staging import cleanup_loop as cleanup_upload_staging_loop
from cooper_bot.modules.logging.logsvc import LogService
from cooper_bot.commands.commands import dispatch, BotState, conv_key, notify_admin_error, _STATE_TTL_PENDING_HANDIN_SECONDS
from cooper_bot.modules.permissions.permsvc import PermService
from cooper_bot.modules.handin.handinsvc import HandinService
from cooper_bot.modules.handin.pending import PendingHandin
from cooper_bot.modules.ai.aisvc import AIService
from cooper_bot.modules.ai.search_bridge import start_kimi_search_bridge
from cooper_bot.modules.calendar.daily_calendar import DailyCalendarService
from cooper_bot.modules.calendar.editor_duty import EditorDutyService
from cooper_bot.modules.calendar.editorial_replica import create_replica
from cooper_bot.modules.calendar.group_speech import GroupSpeechService
from cooper_bot.modules.calendar.manuscript_review import ManuscriptReviewService
from cooper_bot.modules.calendar.submission import GROUP_ID as SUBMISSION_GROUP_ID, SubmissionService
from cooper_bot.modules.calendar.submission_followup import SubmissionFollowupService
from cooper_bot.modules.calendar.submission_labels import SubmissionLabelService
from cooper_bot.modules.calendar.topic_reminder import TopicReminderService
from cooper_bot.modules.history.historysvc import MessageHistoryService
from cooper_bot.modules.history.event_recovery import delivery_key, mark_replay
from cooper_bot.modules.history.offline_sync import configured_ids, recover_scopes
from cooper_bot.modules.history.recovery_store import RecoveryStore
from cooper_bot.modules.email_notify.mail_notify import EmailNotifyService
from cooper_bot.modules.vision.vision_skill import VisionSkill
from cooper_bot.modules.wechat_mp.factory import create_wechat_draft_service
from cooper_bot.modules.moderation.service import ModerationService
from cooper_bot.commands.kick_commands import handle_kick_command, parse_kick_command, personal_level
from cooper_bot.modules.ai.message_context import is_self_message, positive_id

log = Logger("bot", "INFO")

# 允许不同会话并发处理，避免大文件发送阻塞全局。
MAX_DISPATCH_CONCURRENCY = 32
CONV_LOCK_TTL_SECONDS = 30.0 * 60.0
CONV_LOCK_SWEEP_INTERVAL_SECONDS = 60.0
# Manual switch:
# - Set True for one startup after you manually adjust subject folders.
# - It writes current classified file hashes into ai_material_scan_marks.json.
# - Then set it back to False.
REBUILD_MATERIAL_SCAN_MARKS_ON_STARTUP = False
_INSTANCE_LOCK_HANDLE = None
# 启动后后台同步任务；由 run_forever() 在退出时统一取消并 await。
_POST_SYNC_TASK: "asyncio.Task | None" = None
_MATERIAL_SYNC_TASK: "asyncio.Task | None" = None


def _observe_chat_stream(aisvc, vision_skill, data):
    if data.get("post_type") in ("message", "message_sent") and data.get("message_type") in ("group", "private"):
        slots = []
        if vision_skill is not None and getattr(vision_skill, "ready", False) and getattr(vision_skill, "capture_context_images", False):
            try:
                slots = vision_skill.create_slots_from_event(data, message_id=str(data.get("message_id") or ""))
            except Exception as exc:
                log.warning(f"Context slots unavailable: {type(exc).__name__}")
        observer = getattr(aisvc, "observe_onebot_event", None)
        if callable(observer):
            try:
                sequence = observer(data, vision_slots=slots)
                if type(sequence) is int:
                    data["_chat_ingest_seq"] = sequence
            except Exception as exc:
                log.warning(f"Context observation failed: {type(exc).__name__}")
    return is_self_message(data)


def _schedule_friend_completion(api, ctx, data: dict, text: str, pending: set[int]):
    if not AUTO_APPROVE_FRIEND_REQUEST:
        return None

    post_type = data.get("post_type")
    flag = ""
    if post_type == "request" and data.get("request_type") == "friend":
        user_id = positive_id(data.get("user_id"))
        flag = str(data.get("flag") or "").strip()
    elif post_type == "notice" and data.get("notice_type") in ("friend_add", "cooper_friend_request"):
        user_id = positive_id(data.get("user_id"))
        if data.get("notice_type") == "cooper_friend_request":
            flag = str(data.get("flag") or "").strip()
    elif (
        post_type == "message" and ctx is not None and data.get("message_type") == "private"
        and data.get("sub_type") != "group" and text.strip() == "请求添加你为好友"
    ):
        user_id = ctx.user_id
    else:
        return None

    if not user_id or user_id == positive_id(data.get("self_id")):
        return None
    if user_id in pending:
        return None

    async def _complete():
        try:
            resp = await api.complete_friend_request(user_id, AUTO_APPROVE_FRIEND_REMARK, flag=flag)
            if post_type == "request" and flag and (resp or {}).get("message") == "不支持的Api cooper_complete_friend_request":
                resp = await api.set_friend_add_request(flag, approve=True, remark=AUTO_APPROVE_FRIEND_REMARK)
                if not resp or resp.get("status") != "ok" or resp.get("retcode", 0) != 0:
                    log.warning("好友申请自动通过未确认，请检查 NapCat 审批接口")
                return

            if resp and resp.get("status") == "ok" and resp.get("retcode", 0) == 0:
                result = resp.get("data") or {}
                if result.get("is_friend") is True:
                    return
                if result.get("reciprocal") == "sent":
                    log.info("QQ 已接收回加申请，等待好友关系确认")
                    return
                if result.get("reciprocal") == "pending":
                    return
                reason = {
                    "native_unavailable": "QQ 原生回加接口不可用",
                    "setting_unavailable": "未能读取对方的好友验证设置",
                    "verification_required": "对方的好友验证设置需要人工处理",
                    "request_not_confirmed": "QQ 未确认回加申请",
                }.get(result.get("reason"))
                if reason:
                    log.warning(f"好友关系补全未确认：{reason}")
                    return
            log.warning("好友关系补全未确认，请检查 NapCat 好友插件或 QQ 验证状态")
        except Exception as e:
            log.warning(f"处理好友申请失败: {type(e).__name__}")

    task = asyncio.create_task(_complete())
    pending.add(user_id)
    task.add_done_callback(lambda _: pending.discard(user_id))
    return task


def _acquire_single_instance_lock() -> bool:
    global _INSTANCE_LOCK_HANDLE
    if _INSTANCE_LOCK_HANDLE is not None:
        return True

    lock_path = CLIENT_LOCK_PATH
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = open(lock_path, "a+b")
    try:
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

        fh.seek(0)
        fh.truncate()
        fh.write(f"{os.getpid()}\n".encode("ascii", errors="ignore"))
        fh.flush()
    except Exception:
        fh.close()
        return False

    _INSTANCE_LOCK_HANDLE = fh
    return True


def _lock_path_text() -> str:
    return str(CLIENT_LOCK_PATH.resolve())

async def run_forever():
    """进程入口：创建共享服务、启动搜索桥，并在退出时统一清理资源。"""
    if not _acquire_single_instance_lock():
        log.warning(f"检测到已有其他 bot 实例在运行，当前进程退出。lock={_lock_path_text()}")
        return

    log.enable_vision_failure_log(LOG_DIR / "vision_failures.log")
    log.info(f"Bot 启动：pid={os.getpid()} lock={_lock_path_text()}")
    filesvc = FileService(log)
    filesvc.ensure_dirs()
    state = BotState()
    perm = PermService(PERM_DB_PATH)
    handin = HandinService(log)
    aisvc = AIService(log)
    vision_skill = VisionSkill(log)
    try:
        moderation_service = ModerationService(log=log)
    except Exception as e:
        moderation_service = None
        log.warning(f"反广告审核服务初始化失败，将保持关闭: {e}")
    calendar_service = DailyCalendarService(log, aisvc)
    email_notify_service = EmailNotifyService(log, aisvc)
    history_service = MessageHistoryService(state_path=STATE_DIR / "context_history_state.json",
                                            store=RecoveryStore(STATE_DIR / "qq_recovery.sqlite3"))
    aisvc.message_history = history_service
    submission_labels = SubmissionLabelService(log)
    try:
        editor_duty_service = EditorDutyService(log)
    except Exception as e:
        editor_duty_service = None
        log.warning(f"编辑值班提醒初始化失败: {type(e).__name__}")
    media_group_id = editor_duty_service.group_id if editor_duty_service is not None else 0
    if media_group_id == submission_labels.group_id:
        media_group_id = 0
        editor_duty_service = None
    speech_service = None
    submission_service = None
    topic_state = f"{media_group_id}.json" if media_group_id and media_group_id != SUBMISSION_GROUP_ID else "state.json"
    topic_reminder_service = TopicReminderService(log, state_path=STATE_DIR / "topic_reminder" / topic_state)
    if media_group_id:
        speech_service = GroupSpeechService(log, group_id=media_group_id, history_service=history_service)
        submission_service = SubmissionService(log, editor_duty=editor_duty_service, history=history_service,
                                               gateway=aisvc.gateway, vision=vision_skill, group_id=media_group_id,
                                               submission_labels=submission_labels)
        log.info("媒体群功能已启用")
        if submission_service.mode == "admin":
            log.info(f"投稿线索管理员测试模式，接收人数={len(submission_service.admins)}")
        elif submission_service.mode == "editors":
            log.info("投稿线索按排班私聊当值编辑")

    editorial_replicas = []
    for group_id in sorted(EDITORIAL_WORKFLOW_EXTRA_GROUP_IDS - {media_group_id, submission_labels.group_id}):
        try:
            editorial_replicas.append(create_replica(
                log, group_id, history=history_service, gateway=aisvc.gateway, vision=vision_skill,
                roster_group_id=media_group_id or group_id, submission_labels=submission_labels,
            ))
        except (OSError, ValueError) as exc:
            log.warning(f"额外群媒体功能初始化失败：群 {group_id} ({type(exc).__name__})")
    if editorial_replicas:
        log.info(f"额外群媒体功能已启用（{len(editorial_replicas)} 个群）")

    search_bridge = None
    manuscript_reviews = {}
    review_group_ids = set(MANUSCRIPT_REVIEW_EXTRA_GROUP_IDS) - {submission_labels.group_id}
    review_group_ids.update(replica.group_id for replica in editorial_replicas)
    if media_group_id:
        review_group_ids.add(media_group_id)
    if review_group_ids:
        rules_path = PRIVATE_CONFIG_DIR / "calendar" / "manuscript_review_rules.txt"
        try:
            with rules_path.open("rb") as rules_file:
                rules_bytes = rules_file.read(65537)
            if len(rules_bytes) > 65536:
                raise ValueError("rules too large")
            rules = rules_bytes.decode("utf-8-sig")
            if not rules.strip():
                raise ValueError("rules empty")
            notify_groups = {}
            notify_path = PRIVATE_CONFIG_DIR / "calendar" / "manuscript_review_notify.json"
            try:
                configured = json.loads(notify_path.read_text(encoding="utf-8-sig"))
                if not isinstance(configured, dict):
                    raise ValueError("manuscript review notification groups must be an object")
                notify_groups = configured
            except FileNotFoundError:
                pass
            except (OSError, ValueError) as exc:
                log.warning(f"审稿提醒配置读取失败 ({type(exc).__name__})")
            manuscript_reviews = {
                group_id: ManuscriptReviewService(
                    log, group_id=group_id, gateway=aisvc.gateway, vision=vision_skill,
                    rules=rules, history=history_service, notify_users=notify_groups.get(str(group_id), ()),
                )
                for group_id in sorted(review_group_ids)
            }
            log.info(f"稿件格式审稿已启用（{len(manuscript_reviews)} 个群，直发等待 20 秒，回看 60 秒）")
        except FileNotFoundError:
            pass
        except (OSError, ValueError) as exc:
            log.warning(f"媒体群稿件规则读取失败 ({type(exc).__name__})")
    submission_followup = None
    if submission_service is not None and submission_service.mode == "editors" and media_group_id in manuscript_reviews:
        review = manuscript_reviews[media_group_id]
        submission_followup = SubmissionFollowupService.from_config(
            log, labels=submission_labels, duty=editor_duty_service, review=review, history=history_service,
        )
        if submission_followup is not None:
            submission_labels.followup = submission_followup
            review.on_draft = submission_followup.record_review
            log.info("媒体群疑似投稿跟进已启用")
    context_cleanup = asyncio.create_task(history_service.store.cleanup_loop(log))
    wechat_drafts = create_wechat_draft_service(log, aisvc.gateway, allowed_group_ids=manuscript_reviews)
    try:
        # Kimi CLI 的 WebSearch 需要一个搜索服务端点；失败只记日志，不影响其他功能。
        search_bridge = start_kimi_search_bridge(log)
        await _run_bot_loop(
            aisvc=aisvc,
            vision_skill=vision_skill,
            filesvc=filesvc,
            state=state,
            perm=perm,
            handin=handin,
            calendar_service=calendar_service,
            email_notify_service=email_notify_service,
            moderation_service=moderation_service,
            editor_duty_service=editor_duty_service,
            speech_service=speech_service,
            topic_reminder_service=topic_reminder_service,
            submission_service=submission_service,
            submission_labels=submission_labels,
            submission_followup=submission_followup,
            manuscript_reviews=manuscript_reviews,
            editorial_replicas=editorial_replicas,
            wechat_drafts=wechat_drafts,
        )
    finally:
        context_cleanup.cancel()
        await asyncio.gather(context_cleanup, return_exceptions=True)
        await _cleanup_runtime(log, search_bridge, aisvc)


async def _run_bot_loop(
    *,
    aisvc,
    vision_skill,
    filesvc,
    state,
    perm,
    handin,
    calendar_service,
    email_notify_service,
    moderation_service=None,
    editor_duty_service=None,
    speech_service=None,
    topic_reminder_service=None,
    submission_service=None,
    submission_labels=None,
    submission_followup=None,
    manuscript_reviews=None,
    editorial_replicas=(),
    wechat_drafts=None,
):
    global _POST_SYNC_TASK, _MATERIAL_SYNC_TASK
    label_group_id = submission_labels.group_id if submission_labels is not None else None
    manuscript_reviews = manuscript_reviews or {}
    speech_groups = {replica.group_id: replica.speech for replica in editorial_replicas}
    duty_groups = {replica.group_id: replica.editor_duty for replica in editorial_replicas}
    submission_groups = {replica.group_id: replica.submission for replica in editorial_replicas}
    if speech_service is not None:
        speech_groups[speech_service.group_id] = speech_service
    if editor_duty_service is not None:
        duty_groups[editor_duty_service.group_id] = editor_duty_service
    if submission_service is not None:
        submission_groups[submission_service.group_id] = submission_service
    editorial_schedulers = [*duty_groups.values(), *speech_groups.values()]
    if topic_reminder_service is not None:
        editorial_schedulers.append(topic_reminder_service)
    editorial_schedulers.extend(replica.topics for replica in editorial_replicas)

    if REBUILD_MATERIAL_SCAN_MARKS_ON_STARTUP:
        try:
            mark_stats = await aisvc.rebuild_material_scan_marks_from_current_layout()
            log.info(
                "AI 整理：已根据当前目录重建标记 "
                f"(scanned={int(mark_stats.get('scanned', 0))}, "
                f"marked={int(mark_stats.get('marked', 0))}, "
                f"hash_failed={int(mark_stats.get('hash_failed', 0))}, "
                f"duplicates={int(mark_stats.get('duplicates', 0))})"
            )
        except Exception as e:
            log.warning(f"AI 整理：根据当前目录重建标记失败: {e}")

    try:
        await aisvc.bootstrap_sync()
    except Exception as e:
        log.warning(f"AI 快速启动失败（将继续运行基础功能）: {e}")
    else:
        log.info("AI 快速启动就绪；Bot 已可响应，启动后同步将在后台继续运行")

    async def _build_file_search_index() -> None:
        try:
            log.info("普通 /find 索引：启动后后台构建开始")
            find_stats = await asyncio.to_thread(filesvc.build_find_index)
            log.info(
                "普通 /find 索引：启动后后台构建完成 "
                f"(目录={int(find_stats.get('dirs', 0))}, 文件={int(find_stats.get('files', 0))}, 条目={int(find_stats.get('entries', 0))})"
            )
        except Exception as e:
            log.warning(f"普通 /find 索引：启动后后台构建失败: {e}")

    async def _run_material_sync() -> None:
        if _POST_SYNC_TASK is not None:
            await asyncio.shield(_POST_SYNC_TASK)

        sync_catalog = getattr(aisvc, "sync_material_catalog_batch", None)
        if not callable(sync_catalog):
            return

        legacy_started = False
        catalog_initialized = False
        while True:
            # Use the same timestamp for selecting the window and computing the wait.
            now = datetime.now().astimezone()
            start, end = material_window(now)
            if now < start:
                log.info(f"资料库后台解析已暂停，下次开放：{start:%Y-%m-%d %H:%M}（北京时间）")
                await asyncio.sleep((start - now).total_seconds())
                continue

            if not legacy_started:
                legacy_started = True
                try:
                    await aisvc.bootstrap_post_startup_sync(scheduled=True)
                except Exception as e:
                    log.warning(f"AI 启动后同步失败: {e}")
                else:
                    log.info("AI 启动后同步已完成")
                await _build_file_search_index()
                continue

            try:
                stats = await sync_catalog()
                if stats.get("processed"):
                    log.info(
                        f"资料目录：本批处理 {stats['processed']} 份，提取标签 {stats['classified']} 份，"
                        f"无正文 {stats['no_text']} 份，待重试异常 {stats['failures']} 份"
                    )
                if catalog_initialized and stats.get("layout_changed"):
                    await _build_file_search_index()
                if stats:
                    catalog_initialized = True
            except Exception as e:
                log.warning(f"资料目录同步失败：{type(e).__name__}")
            await asyncio.sleep(max(0, min(5 * 60, (end - datetime.now().astimezone()).total_seconds())))

    try:
        _POST_SYNC_TASK = asyncio.create_task(_build_file_search_index())
        _POST_SYNC_TASK.add_done_callback(_log_post_sync_task_result)
        _MATERIAL_SYNC_TASK = asyncio.create_task(_run_material_sync())
        _MATERIAL_SYNC_TASK.add_done_callback(_log_post_sync_task_result)
    except Exception as e:
        log.warning(f"启动后后台同步任务调度失败: {e}")

    history_service = getattr(aisvc, "message_history", None)
    recovery_store = getattr(history_service, "store", None)
    pending_handin = PendingHandin(state, handin, recovery_store, _STATE_TTL_PENDING_HANDIN_SECONDS) if recovery_store is not None else None
    recovery_groups = [group for group in configured_ids(QQ_RECOVERY_GROUP_IDS) if group != label_group_id]
    recovery_peers = configured_ids(QQ_RECOVERY_PRIVATE_IDS)
    if recovery_store is not None:
        log.info(f"QQ 离线主动补查范围：群聊 {len(recovery_groups)}，私聊 {len(recovery_peers)}")
    bot_id = None
    while True:
        try:
            async with websockets.connect(
                WS_URI,
                open_timeout=120,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=2 ** 22,
            ) as ws:
                # action 走 HTTP，WS 仅收事件（可显著减少超时/卡顿/误报失败）
                connected_at = int(time.time())
                qq_online = None

                async def _on_send_confirmed(*, scene, target_id, message, message_id):
                    if label_group_id and scene == "group" and target_id == label_group_id:
                        return
                    observer = getattr(aisvc, "observe_send_ack", None)
                    if callable(observer):
                        observer(scene=scene, target_id=target_id, message=message, message_id=message_id)
                    if recovery_store is not None and bot_id:
                        event = {"post_type": "message_sent", "message_type": scene, "self_id": bot_id,
                                 "user_id": bot_id, "time": int(time.time()), "message_id": message_id,
                                 "message": message, "group_id" if scene == "group" else "target_id": target_id}
                        await history_service.observe_context(event, confirmed_send=True)

                api = OneBotAPI(ws, log, http_base=HTTP_BASE, http_token=HTTP_TOKEN,
                                on_send_confirmed=_on_send_confirmed if recovery_store is not None or label_group_id else
                                getattr(aisvc, "observe_send_ack", None))
                if history_service is not None:
                    history_service.on_connect()
                for submissions in submission_groups.values():
                    submissions.on_connect()
                for review in manuscript_reviews.values():
                    review.on_connect(connected_at)
                logsvc = LogService(LOG_DIR, log)
                dispatch_sem = asyncio.Semaphore(MAX_DISPATCH_CONCURRENCY)
                conv_locks: Dict[str, asyncio.Lock] = {}
                conv_lock_last_used: Dict[str, float] = {}
                last_conv_lock_sweep = 0.0
                inflight: Set[asyncio.Task] = set()
                pending_friend_requests: set[int] = set()
                recovery_task = None
                pending_recovery_upper = None

                def _sweep_conv_locks(now_ts: float) -> None:
                    nonlocal last_conv_lock_sweep
                    if (now_ts - last_conv_lock_sweep) < CONV_LOCK_SWEEP_INTERVAL_SECONDS:
                        return
                    stale_before = now_ts - CONV_LOCK_TTL_SECONDS
                    for k, ts in list(conv_lock_last_used.items()):
                        try:
                            ts_val = float(ts)
                        except Exception:
                            ts_val = 0.0
                        if ts_val >= stale_before:
                            continue
                        lk = conv_locks.get(k)
                        if lk is not None and lk.locked():
                            continue
                        conv_lock_last_used.pop(k, None)
                        conv_locks.pop(k, None)
                    last_conv_lock_sweep = now_ts

                async def _observe_editor_duty(duty, data: dict):
                    try:
                        await duty.observe_event(api, data)
                    except Exception as e:
                        log.warning(f"编辑值班消息记录失败: {type(e).__name__}")

                async def _observe_speech(speech, data: dict):
                    try:
                        await speech.observe_event(data)
                    except Exception as exc:
                        log.warning(f"群发言统计记录失败: {type(exc).__name__}")

                async def _handle_one_event(ctx, data: dict, text: str):
                    actor_bot = positive_id(data.get("self_id"))
                    ctx._qq_source_bot = actor_bot
                    delivery = delivery_key(data) if recovery_store is not None and actor_bot else None
                    replay = data.get("_qq_replayed")

                    async def claim_delivery():
                        if not delivery:
                            return not replay
                        stamp = min(positive_id(data.get("time")) or int(time.time()), int(time.time()))
                        try:
                            return await recovery_store.claim(actor_bot, *delivery, stamp, replay=bool(replay),
                                                              status="pending" if replay == "confirm" else "started")
                        except Exception as exc:
                            log.warning(f"QQ 消息处理记录写入失败: {type(exc).__name__}")
                            return None

                    kick_command = parse_kick_command(data, text, ctx) if not replay else None
                    if kick_command is not None:
                        if not await claim_delivery():
                            return
                        control_token = None
                        actor_level = personal_level(getattr(ctx, "user_id", 0), perm)
                        if (
                            moderation_service is not None
                            and actor_level in (2, 3)
                            and getattr(ctx, "scene", None) == "group"
                            and kick_command.action in {"on", "off"}
                            and not kick_command.arguments
                        ):
                            raw_self_id = data.get("self_id")
                            raw_group_id = data.get("group_id")
                            if (
                                not isinstance(raw_self_id, bool)
                                and not isinstance(raw_group_id, bool)
                                and str(raw_self_id or "").isascii()
                                and str(raw_self_id or "").isdigit()
                                and str(raw_group_id or "").isascii()
                                and str(raw_group_id or "").isdigit()
                                and int(raw_self_id) > 0
                                and int(raw_group_id) > 0
                            ):
                                control_token = moderation_service.begin_control(
                                    (int(raw_self_id), int(raw_group_id)),
                                    enabled=kick_command.action == "on",
                                )
                        try:
                            await handle_kick_command(
                                service=moderation_service,
                                api=api,
                                ctx=ctx,
                                evt=data,
                                text=text,
                                perm=perm,
                                aisvc=aisvc,
                                vision_skill=vision_skill,
                                control_token=control_token,
                            )
                        except Exception as e:
                            log.exception(f"/kick 命令处理异常: {e}")
                        else:
                            if delivery:
                                await recovery_store.complete(actor_bot, *delivery)
                        return

                    now_ts = time.time()
                    _sweep_conv_locks(now_ts)
                    private_handin = pending_handin is not None and ctx.scene in ("private_friend", "private_group")
                    key = f"p:{ctx.user_id}" if private_handin else conv_key(ctx)
                    lock = conv_locks.get(key)
                    if lock is None:
                        lock = asyncio.Lock()
                        conv_locks[key] = lock
                    conv_lock_last_used[key] = now_ts

                    async with dispatch_sem:
                        async with lock:
                            conv_lock_last_used[key] = time.time()
                            save_handin = None
                            try:
                                claimed = await claim_delivery()
                                if claimed is None:
                                    return False
                                if not claimed:
                                    return True
                                if moderation_service is not None and not replay:
                                    try:
                                        await moderation_service.observe_event(ctx, data)
                                    except Exception as e:
                                        log.warning(f"反广告消息记录失败: {type(e).__name__}")
                                event_bot = positive_id(data.get("self_id"))
                                if private_handin and event_bot:
                                    await pending_handin.restore(event_bot, ctx.user_id)
                                    before = deepcopy(pending_handin.capture(ctx.user_id))

                                    async def save_handin():
                                        nonlocal before
                                        current = deepcopy(pending_handin.capture(ctx.user_id))
                                        if current != before:
                                            await pending_handin.save(event_bot, ctx.user_id, current)
                                            before = current

                                    ctx._save_pending_handin = save_handin
                                await dispatch(
                                    api=api,
                                    ctx=ctx,
                                    evt=data,
                                    text=text,
                                    filesvc=filesvc,
                                    logsvc=logsvc,
                                    state=state,
                                    handin=handin,
                                    perm=perm,
                                    aisvc=aisvc,
                                    vision_skill=vision_skill,
                                    calendar_service=calendar_service,
                                    moderation=moderation_service,
                                    wechat_drafts=wechat_drafts,
                                )
                                if save_handin is not None:
                                    await save_handin()
                                if delivery:
                                    await recovery_store.complete(actor_bot, *delivery)
                            except Exception as e:
                                log.exception(f"dispatch 异常: {e}")
                                await notify_admin_error(api, ctx, "dispatch", e, logsvc)
                            finally:
                                if save_handin is not None:
                                    try:
                                        await save_handin()
                                    except Exception as exc:
                                        log.warning(f"交件进度落盘失败: {type(exc).__name__}")
                                conv_lock_last_used[key] = time.time()
                    return True

                async def _route_recovered(data, upper):
                    if bot_id and positive_id(data.get("self_id")) != bot_id:
                        return False
                    stamp = positive_id(data.get("time"))
                    if not stamp or stamp >= upper:
                        return True
                    text = get_text(data)
                    if not mark_replay(data, upper, text) or not data.get("_qq_replayed"):
                        return True
                    try:
                        await history_service.observe_context(data)
                    except Exception as exc:
                        log.warning(f"QQ 补查上下文落盘失败: {type(exc).__name__}")
                    ctx = build_ctx(data, perm=perm)
                    if ctx is None:
                        return True
                    ctx._ai_chat_context_aisvc = aisvc
                    ctx._qq_recovery_store = recovery_store
                    return await _handle_one_event(ctx, data, text)

                async def _recover_offline():
                    nonlocal pending_recovery_upper
                    # Give WS replay priority without including messages sent after reconnect.
                    await asyncio.sleep(2)
                    while pending_recovery_upper is not None:
                        upper, pending_recovery_upper = pending_recovery_upper, None
                        failures = 0
                        while pending_recovery_upper is None:
                            try:
                                result = await recover_scopes(
                                    api, history_service, recovery_groups, recovery_peers,
                                    _route_recovered, log, upper=upper,
                                )
                                if result:
                                    break
                                if getattr(result, "continuing", False):
                                    failures = 0
                                    continue
                            except Exception as exc:
                                log.warning(f"QQ 离线补查未完成: {type(exc).__name__}")
                            failures += 1
                            if failures >= 3:
                                log.warning("QQ 离线补查三次未能推进，保留检查点")
                                break
                            if pending_recovery_upper is None:
                                await asyncio.sleep(30)

                def _schedule_recovery():
                    nonlocal recovery_task, pending_recovery_upper
                    if recovery_store is None or not (recovery_groups or recovery_peers):
                        return
                    pending_recovery_upper = max(pending_recovery_upper or 0, connected_at)
                    if recovery_task is None or recovery_task.done():
                        recovery_task = asyncio.create_task(_recover_offline())

                log.info("已连接至服务器")
                if moderation_service is not None:
                    try:
                        await moderation_service.start(api, aisvc, vision_skill, perm)
                    except Exception as e:
                        log.warning(f"反广告审核服务未能绑定当前连接: {type(e).__name__}")
                cleanup_task = asyncio.create_task(logsvc.cleanup_loop())
                upload_cleanup_task = asyncio.create_task(
                    cleanup_upload_staging_loop(log, core_config.UPLOAD_GROUP_HOST_DIR, core_config.UPLOAD_PRIVATE_HOST_DIR)
                )
                scheduler_task = asyncio.create_task(handin.scheduler_loop(api))
                calendar_task = asyncio.create_task(calendar_service.scheduler_loop(api))
                email_notify_task = asyncio.create_task(email_notify_service.scheduler_loop(api))
                editorial_tasks = [
                    asyncio.create_task(service.scheduler_loop(api)) for service in editorial_schedulers
                ]
                followup_task = None
                if submission_followup is not None:
                    followup_task = asyncio.create_task(submission_followup.scheduler_loop(
                        api, lambda: bot_id if qq_online is not False else None,
                    ))
                _schedule_recovery()

                try:
                    async for message in ws:
                        data = None
                        try:
                            try:
                                data = json.loads(message)
                            except Exception as e:
                                raw_preview = str(message)
                                if len(raw_preview) > 240:
                                    raw_preview = raw_preview[:240] + "...(truncated)"
                                log.warning(f"WS message parse failed: err={e}; raw={raw_preview!r}")
                                continue

                            if not isinstance(data, dict):
                                log.warning(f"WS message ignored: expected JSON object, got {type(data).__name__}")
                                continue

                            if history_service is not None:
                                history_service.observe_status(data)
                            if data.get("post_type") == "meta_event" and data.get("meta_event_type") == "heartbeat":
                                status = data.get("status")
                                online = status.get("online") if isinstance(status, dict) else None
                                if type(online) is bool:
                                    if qq_online is False and online:
                                        connected_at = int(time.time())
                                        for review in manuscript_reviews.values():
                                            review.on_connect(connected_at)
                                        _schedule_recovery()
                                        for duty in duty_groups.values():
                                            duty.request_recovery()
                                    qq_online = online

                            if "echo" in data:
                                api.feed_response(data)
                                if "post_type" not in data:
                                    continue
                            event_bot = positive_id(data.get("self_id"))
                            if event_bot and bot_id and event_bot != bot_id:
                                log.warning("忽略当前连接中机器人账号不匹配的 QQ 事件")
                                continue
                            bot_id = event_bot or bot_id
                            group_id = positive_id(data.get("group_id"))
                            if label_group_id and group_id == label_group_id:
                                if data.get("post_type") == "message" and data.get("message_type") == "group":
                                    task = asyncio.create_task(submission_labels.observe_event(api, data))
                                    inflight.add(task)
                                    task.add_done_callback(inflight.discard)
                                continue
                            if (submission_followup is not None and group_id == submission_followup.group_id
                                    and data.get("post_type") == "notice" and data.get("notice_type") == "group_recall"):
                                try:
                                    await submission_followup.observe_recall(data)
                                except Exception as exc:
                                    log.warning(f"疑似投稿跟进撤回登记失败 ({type(exc).__name__})")
                            context_visible = True
                            if recovery_store is not None:
                                try:
                                    context_visible = await history_service.observe_context(data)
                                except Exception as exc:
                                    log.warning(f"QQ 上下文落盘失败: {type(exc).__name__}")
                            if (speech := speech_groups.get(group_id)) is not None:
                                speech_observation = asyncio.create_task(_observe_speech(speech, data))
                                inflight.add(speech_observation)
                                speech_observation.add_done_callback(lambda t: inflight.discard(t))
                            if (duty := duty_groups.get(group_id)) is not None:
                                duty_observation = asyncio.create_task(_observe_editor_duty(duty, data))
                                inflight.add(duty_observation)
                                duty_observation.add_done_callback(lambda t: inflight.discard(t))
                            if (_observe_chat_stream(aisvc, vision_skill, data) if context_visible else is_self_message(data)):
                                continue

                            text = get_text(data)
                            if recovery_store is not None and not mark_replay(data, connected_at, text):
                                continue
                            if not data.get("_qq_replayed"):
                                submissions = submission_groups.get(group_id)
                                if submissions is not None:
                                    submissions.observe_event(api, data)
                                review = manuscript_reviews.get(group_id)
                                if review is not None:
                                    review.observe_event(api, data)
                            ctx = build_ctx(data, perm=perm)
                            if not ctx:
                                text = ""
                            friend_task = _schedule_friend_completion(api, ctx, data, text, pending_friend_requests)
                            if friend_task is not None:
                                inflight.add(friend_task)
                                friend_task.add_done_callback(lambda t: inflight.discard(t))
                            if not ctx:
                                continue
                            setattr(ctx, "_ai_chat_context_aisvc", aisvc)
                            setattr(ctx, "_chat_ingest_seq", data.get("_chat_ingest_seq"))
                            ctx._qq_recovery_store = recovery_store

                            task = asyncio.create_task(_handle_one_event(ctx, data, text))
                            inflight.add(task)
                            task.add_done_callback(lambda t: inflight.discard(t))
                        except Exception as e:
                            post_type = data.get("post_type") if isinstance(data, dict) else None
                            request_type = data.get("request_type") if isinstance(data, dict) else None
                            notice_type = data.get("notice_type") if isinstance(data, dict) else None
                            message_type = data.get("message_type") if isinstance(data, dict) else None
                            has_echo = ("echo" in data) if isinstance(data, dict) else False
                            log.exception(
                                "WS message handling failed: "
                                f"post_type={post_type!r} request_type={request_type!r} "
                                f"notice_type={notice_type!r} message_type={message_type!r} "
                                f"has_echo={has_echo} err={e}"
                            )
                            continue
                finally:
                    if followup_task is not None:
                        followup_task.cancel()
                        await asyncio.gather(followup_task, return_exceptions=True)
                    if recovery_task is not None:
                        recovery_task.cancel()
                        await asyncio.gather(recovery_task, return_exceptions=True)
                    for submissions in submission_groups.values():
                        await submissions.close()
                    for review in manuscript_reviews.values():
                        await review.close()
                    for task in editorial_tasks:
                        task.cancel()
                    await asyncio.gather(*editorial_tasks, return_exceptions=True)
                    if moderation_service is not None:
                        await moderation_service.close()
                    if wechat_drafts is not None:
                        await wechat_drafts.close()
                    for t in (cleanup_task, upload_cleanup_task, scheduler_task, calendar_task, email_notify_task):
                        t.cancel()
                    await asyncio.gather(
                        cleanup_task,
                        upload_cleanup_task,
                        scheduler_task,
                        calendar_task,
                        email_notify_task,
                        return_exceptions=True,
                    )

                    # 连接断开时尽量回收在途任务，避免跨连接残留。
                    pending = list(inflight)
                    if pending:
                        done, waiting = await asyncio.wait(pending, timeout=2.0)
                        for t in waiting:
                            t.cancel()
                        if waiting:
                            await asyncio.gather(*waiting, return_exceptions=True)

        except Exception as e:
            log.error(f"连接断开/异常：{e}")
            await asyncio.sleep(2)

def _log_post_sync_task_result(task: asyncio.Task) -> None:
    """启动后后台同步任务的 done callback：取消属正常退出，只有真实异常才记日志。"""
    try:
        task.result()
    except asyncio.CancelledError:
        return
    except Exception as e:
        log.warning(f"启动后后台同步任务异常: {e}")


async def _cleanup_runtime(logger, search_bridge, aisvc) -> None:
    """退出清理：取消后台同步任务、停止搜索桥、关闭 AIService。

    清理过程中的异常只记录，不中断后续清理，也不覆盖原始退出异常。
    """
    for task in (_MATERIAL_SYNC_TASK, _POST_SYNC_TASK):
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as e:
                logger.warning(f"启动后后台同步任务清理异常: {e}")

    if search_bridge is not None:
        try:
            search_bridge.stop()
        except Exception as e:
            logger.warning(f"Kimi 搜索桥停止失败: {e}")

    try:
        await aisvc.aclose()
    except Exception as e:
        logger.warning(f"AI 服务关闭失败: {e}")


if __name__ == "__main__":
    asyncio.run(run_forever())
