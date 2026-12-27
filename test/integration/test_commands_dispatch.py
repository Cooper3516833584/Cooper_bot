from __future__ import annotations

import asyncio
import json
from pathlib import Path
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import cooper_bot.commands.commands as commands


class _DummyLogger:
    def __init__(self) -> None:
        self.records: list[tuple[str, str]] = []

    def info(self, msg: str) -> None:
        self.records.append(("info", str(msg)))

    def warning(self, msg: str) -> None:
        self.records.append(("warning", str(msg)))

    def exception(self, msg: str) -> None:
        self.records.append(("exception", str(msg)))


class _DummyLogService:
    def __init__(self) -> None:
        self.log = _DummyLogger()
        self.in_logs: list[str] = []
        self.out_logs: list[str] = []

    def log_in(self, _ctx, text: str) -> None:
        self.in_logs.append(str(text))

    def log_out(self, _ctx, text: str) -> None:
        self.out_logs.append(str(text))


class _ReplyRecorder:
    def __init__(self) -> None:
        self.messages: list[dict] = []

    async def __call__(self, _api, ctx, text: str, _logsvc, force_private_user_id=None) -> None:
        self.messages.append(
            {
                "scene": getattr(ctx, "scene", ""),
                "user_id": getattr(ctx, "user_id", 0),
                "group_id": getattr(ctx, "group_id", None),
                "text": str(text),
                "force_private_user_id": force_private_user_id,
            }
        )


def _make_ctx(
    *,
    scene: str = "group",
    level: int = 1,
    user_id: int = 10001,
    group_id: int | None = 20001,
):
    return SimpleNamespace(
        scene=scene,
        user_id=int(user_id),
        nickname="tester",
        card="tester",
        group_id=group_id,
        group_name="group",
        level=int(level),
    )


def _make_filesvc_stub(find_impl: Mock | None = None, list_impl: Mock | None = None):
    service = commands.FileService()
    service.find = find_impl or Mock(return_value=[])
    service.list_dir = list_impl or Mock(return_value=(True, "目录内容："))
    return service


@pytest.fixture
def dispatch_harness(monkeypatch):
    recorder = _ReplyRecorder()

    async def _noop_group_context(*_args, **_kwargs):
        return None

    async def _noop_pre_state(*_args, **_kwargs):
        return False

    async def _immediate_to_thread(func, *args, **kwargs):
        return func(*args, **kwargs)

    monkeypatch.setattr(commands, "reply", recorder)
    monkeypatch.setattr(commands, "_ensure_group_context_and_schedule_digest", _noop_group_context)
    monkeypatch.setattr(commands, "_handle_pre_dispatch_state", _noop_pre_state)
    monkeypatch.setattr(commands.asyncio, "to_thread", _immediate_to_thread)
    if hasattr(commands, "_AI_REPEAT_GUARD"):
        commands._AI_REPEAT_GUARD.clear()
    return recorder


class _FakeAIService:
    def __init__(self) -> None:
        self.bot_nick = "Cooper_bot"
        self.chat_ready = True
        self.notice_ready = True
        self.semantic_ready = False
        self.fallback_error_reply = "fallback"
        self.remember_user_message = Mock()
        self.remember_assistant_message = Mock()
        self.chat_with_context = AsyncMock(return_value="fake-ai-reply")
        self.chat = AsyncMock(return_value="fake-ai-reply")
        self.extract_notice_url_head = AsyncMock(return_value="")
        self.classify_notice = AsyncMock(return_value=False)
        self.reason_notice = AsyncMock(return_value="")
        self.sanitize_reasoner_output = lambda text: str(text)
        self.is_notice_silent = lambda _text: False
        self.semantic_find_paths = AsyncMock(return_value=[])


@pytest.mark.asyncio
@pytest.mark.parametrize("scene", ["group", "private_friend"])
@pytest.mark.parametrize("level", [1, 2, 3])
@pytest.mark.parametrize("action", ["help", "status", "on", "off", "list", "history", "unknown"])
async def test_memory_reply_stays_in_originating_session(tmp_path, monkeypatch, dispatch_harness, scene, level, action):
    from cooper_bot.modules.memory.service import MemoryService

    monkeypatch.setattr("cooper_bot.modules.memory.service.config.AI_MEMORY_GROUP_ALLOWLIST", set())
    ctx = _make_ctx(scene=scene, level=level, group_id=20001 if scene == "group" else None)
    ai = _FakeAIService()
    ai.memory = MemoryService(enabled=True, db_path=tmp_path / "memory.sqlite3")
    try:
        await commands.dispatch(
            api=SimpleNamespace(), ctx=ctx, evt={"self_id": 10101},
            text=f"/memory {action}", filesvc=SimpleNamespace(),
            logsvc=_DummyLogService(), state=commands.BotState(),
            handin=SimpleNamespace(), perm=SimpleNamespace(get_level=lambda _actor: level), aisvc=ai,
        )
        assert len(dispatch_harness.messages) == 1
        message = dispatch_harness.messages[0]
        assert message["scene"] == scene
        assert message["group_id"] == ctx.group_id
        assert message["user_id"] == ctx.user_id
        assert message["force_private_user_id"] is None
        assert message["text"]
        assert "记忆服务暂时不可用" not in message["text"]
        if level < 2:
            assert "需要权限等级 2 或以上" in message["text"]
        await ai.memory.start()
        scope_ids = await ai.memory.store.scope_ids()
        if scene == "group":
            assert all(":public:group:20001" in scope_id for scope_id in scope_ids)
            if level >= 2 and action == "status":
                assert "profile：public" in message["text"]
        elif level == 3:
            assert all(":admin:private:10001" in scope_id for scope_id in scope_ids)
        ai.chat.assert_not_awaited()
        ai.chat_with_context.assert_not_awaited()
    finally:
        await ai.memory.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("configured_admin", [False, True])
async def test_admin_group_memory_commands_use_public_scope(tmp_path, monkeypatch, dispatch_harness, configured_admin):
    from dataclasses import replace
    from cooper_bot.modules.memory.models import CapturedInput, MemoryIdentity
    from cooper_bot.modules.memory.policy import scope_for
    from cooper_bot.modules.memory.service import MemoryService

    monkeypatch.setattr(commands, "ADMIN_USERS", {10001} if configured_admin else set())
    monkeypatch.setattr("cooper_bot.modules.memory.service.config.AI_MEMORY_GROUP_ALLOWLIST", set())
    ctx = _make_ctx(level=1 if configured_admin else 3)
    ai = _FakeAIService()
    ai.memory = MemoryService(enabled=True, db_path=tmp_path / "memory.sqlite3")
    identity = MemoryIdentity(10101, ctx.user_id, "group", ctx.group_id, "public", True, True)
    scope_id = scope_for(identity)
    reset = AsyncMock()
    ai.message_history = SimpleNamespace(forget_context=reset)

    async def run(action):
        await commands.dispatch(
            api=SimpleNamespace(), ctx=ctx, evt={"self_id": 10101},
            text=f"/memory {action}", filesvc=SimpleNamespace(),
            logsvc=_DummyLogService(), state=commands.BotState(),
            handin=SimpleNamespace(), perm=SimpleNamespace(get_level=lambda _actor: ctx.level), aisvc=ai,
        )
        message = dispatch_harness.messages[-1]
        assert message["force_private_user_id"] is None
        return message["text"]

    try:
        await ai.memory.set_group_enabled(identity, True, "all")
        own = await ai.memory.remember_explicit(identity, "existing public fact")
        other = replace(identity, actor_user_id=10002)
        await ai.memory.remember_explicit(other, "other member fact")
        await ai.memory.capture_passive(identity, CapturedInput("memory-history", "public history", source_kind="passive_chat"))
        assert "profile：public" in await run("status")
        assert "existing public fact" in await run("list")
        assert "other member fact" not in dispatch_harness.messages[-1]["text"]
        assert "existing public fact" in await run("search existing")
        assert "public history" in await run("history")
        assert "已记住" in await run(f"remember --replace {own['fact_id']} updated public fact")
        assert "updated public fact" in await run("list")
        updated = next(row for row in await ai.memory.list_facts(identity) if row["text"] == "updated public fact")
        assert "已遗忘" in await run(f"forget {updated['fact_id']}")
        assert "已记住" in await run("remember retained fact")
        previous = (await ai.memory.store.scope(scope_id))["active_conversation_id"]
        assert "已开始新对话" in await run("new")
        assert (await ai.memory.store.scope(scope_id))["active_conversation_id"] != previous
        assert "retained fact" in await run("list")
        token = (await run("clear")).split("--confirm ")[1].split()[0]
        assert "已清除" in await run(f"clear --confirm {token}")
        assert await ai.memory.list_facts(identity) == []
        assert len(await ai.memory.list_facts(other)) == 1
        assert "已关闭" in await run("off")
        assert not (await ai.memory.store.scope(scope_id))["enabled"]
        assert "已开启" in await run("on")
        assert (await ai.memory.store.scope(scope_id))["enabled"]
        assert "已保存群约定" in await run("group remember shared rule")
        assert "shared rule" in await run("list")
        assert await ai.memory.store.scope_ids() == [scope_id]
        assert reset.await_args_list
        assert all(call.args[0].profile == "public" for call in reset.await_args_list)
    finally:
        await ai.memory.aclose()


class _FakeHandinTask:
    def __init__(
        self,
        *,
        task_id: str,
        group_id: int,
        creator_id: int,
        name: str,
        deadline_ts: float,
        closed: bool = False,
        cancelled: bool = False,
    ) -> None:
        self.task_id = task_id
        self.group_id = int(group_id)
        self.creator_id = int(creator_id)
        self.name = str(name)
        self.deadline_ts = float(deadline_ts)
        self.closed = bool(closed)
        self.cancelled = bool(cancelled)

    def is_active(self, now: float | None = None) -> bool:
        now_ts = time.time() if now is None else float(now)
        return (not self.closed) and (not self.cancelled) and now_ts < self.deadline_ts


def _make_handin_management_stub(tasks: list[_FakeHandinTask]):
    items = list(tasks)
    return SimpleNamespace(
        _tasks={t.task_id: t for t in items},
        list_tasks=Mock(return_value=items),
        list_tasks_by_creator=Mock(
            side_effect=lambda creator_id, include_closed=True: [t for t in items if int(t.creator_id) == int(creator_id)]
        ),
        list_tasks_by_group=Mock(
            side_effect=lambda group_id, include_closed=True: [t for t in items if int(t.group_id) == int(group_id)]
        ),
        list_active_tasks=Mock(side_effect=lambda: [t for t in items if t.is_active()]),
        list_active_tasks_by_group=Mock(
            side_effect=lambda group_id: [t for t in items if int(t.group_id) == int(group_id) and t.is_active()]
        ),
        is_task_gettable=Mock(return_value=True),
        cancel_task=Mock(return_value=(True, "task-cancelled")),
    )


@pytest.mark.asyncio
async def test_consecutive_reply_requires_whitelisted_group_and_text(tmp_path: Path, monkeypatch, dispatch_harness) -> None:
    config_path = tmp_path / "consecutive_reply.json"
    image_dir = tmp_path / "images"
    image_dir.mkdir()
    (image_dir / "reply.jpg").write_bytes(b"image")
    config_path.write_text(
        json.dumps(
            {
                "groups": {
                    "20001": {
                        "连续文本": {
                            "min_count": 3,
                            "reply_image": "reply.jpg",
                        }
                    }
                }
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(commands, "CONSECUTIVE_REPLY_CONFIG_PATH", config_path)
    monkeypatch.setattr(commands, "AUTO_REPLY_IMAGES_DIR", image_dir)
    monkeypatch.setattr(commands, "_CONSECUTIVE_REPLY_CACHE_MTIME", None)
    monkeypatch.setattr(commands, "_CONSECUTIVE_REPLY_CACHE", {})

    state = commands.BotState()
    ctx = _make_ctx(group_id=20001)
    evt = {"post_type": "message", "message_type": "group", "message": [{"type": "text", "data": {"text": "连续文本"}}]}
    for _ in range(3):
        await commands.dispatch(
            api=SimpleNamespace(),
            ctx=ctx,
            evt=evt,
            text="连续文本",
            filesvc=_make_filesvc_stub(),
            logsvc=_DummyLogService(),
            state=state,
            handin=Mock(),
            perm=Mock(),
            aisvc=None,
        )

    assert [item["text"] for item in dispatch_harness.messages] == [
        "[CQ:image,file=file:///bot_auto_replies/reply.jpg]"
    ]

    other_group_state = commands.BotState()
    for _ in range(3):
        await commands.dispatch(
            api=SimpleNamespace(),
            ctx=_make_ctx(group_id=20002),
            evt=evt,
            text="连续文本",
            filesvc=_make_filesvc_stub(),
            logsvc=_DummyLogService(),
            state=other_group_state,
            handin=Mock(),
            perm=Mock(),
            aisvc=None,
        )
    assert len(dispatch_harness.messages) == 1


@pytest.mark.asyncio
async def test_command_find_dispatch(tmp_data_dirs: dict, dispatch_harness) -> None:
    target = Path(tmp_data_dirs["public_dir"]) / "find_dispatch_hit.txt"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("dispatch", encoding="utf-8")

    find_mock = Mock(return_value=[target])
    filesvc = _make_filesvc_stub(find_impl=find_mock)
    ctx = _make_ctx(scene="group", level=1)
    state = commands.BotState()

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/find dispatch",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=state,
        handin=Mock(),
        perm=Mock(),
        aisvc=None,
    )

    assert find_mock.call_count == 1
    assert find_mock.call_args.args[1] == "dispatch"
    assert find_mock.call_args.kwargs["in_dir"] is None
    assert target in state.last_find[commands.conv_key(ctx)]
    assert any("find_dispatch_hit.txt" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_find_sends_every_result_in_one_reply_and_get_uses_latest_search(tmp_data_dirs, dispatch_harness, monkeypatch):
    root = Path(tmp_data_dirs["public_dir"])
    old = [root / f"old_{i:03d}.txt" for i in range(120)]
    fresh = root / "fresh.txt"
    for path in [*old, fresh]:
        path.write_text("sample", encoding="utf-8")
    filesvc = _make_filesvc_stub(find_impl=Mock(side_effect=[old, [fresh]]))
    ctx = _make_ctx(scene="group", level=1)
    state = commands.BotState()
    args = dict(api=SimpleNamespace(), ctx=ctx, evt={"post_type": "message", "message_type": "group"},
                filesvc=filesvc, logsvc=_DummyLogService(), state=state, handin=Mock(), perm=Mock(), aisvc=None)
    await commands.dispatch(text="/find old", **args)
    assert len(dispatch_harness.messages) == 1
    first = dispatch_harness.messages[0]["text"]
    assert "共 120 条" in first
    for number, path in enumerate(old, 1):
        assert f"{number}. 📄 {path.name}" in first
    assert state.last_find[commands.conv_key(ctx)] == old

    def stage_file(_ctx, path, **_kwargs):
        return "/unused", path.name, ""

    stage = Mock(side_effect=stage_file)
    monkeypatch.setattr(commands, "_stage_for_napcat", stage)
    monkeypatch.setattr(commands, "_send_file", AsyncMock(return_value=(True, "")))
    await commands.dispatch(text="/get 120", **args)
    assert stage.call_args.args[1] == old[-1]

    await commands.dispatch(text="/find fresh", **args)
    await commands.dispatch(text="/get 1", **args)
    assert stage.call_args.args[1] == fresh


@pytest.mark.asyncio
async def test_command_find_folder_number_choice_precedes_private_aichat(tmp_data_dirs: dict, dispatch_harness) -> None:
    target_dir = Path(tmp_data_dirs["public_dir"]) / "find_drill_dir"
    child = target_dir / "nested.txt"
    target_dir.mkdir(parents=True, exist_ok=True)
    child.write_text("nested", encoding="utf-8")

    filesvc = _make_filesvc_stub(find_impl=Mock(return_value=[target_dir]))
    ctx = _make_ctx(scene="private_friend", group_id=None, level=1)
    state = commands.BotState()
    aisvc = _FakeAIService()
    evt = {"post_type": "message", "message_type": "private", "sub_type": "friend"}

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt=evt,
        text="/find drill",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=state,
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt=evt,
        text="1",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=state,
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    aisvc.chat_with_context.assert_not_awaited()
    assert child in state.last_find[commands.conv_key(ctx)]
    assert any("find_drill_dir/ 下一级目录与文件" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_removed_ls_command_does_not_list_directories(monkeypatch, dispatch_harness) -> None:
    list_mock = Mock()
    filesvc = _make_filesvc_stub(list_impl=list_mock)
    ctx = _make_ctx(scene="group", level=1)
    monkeypatch.setattr(commands, "_handle_ai_chat_trigger", AsyncMock(return_value=False))

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/ls public",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=None,
    )

    list_mock.assert_not_called()
    assert [one["text"] for one in dispatch_harness.messages] == ["未知命令（用 /help 查看）"]


@pytest.mark.asyncio
async def test_command_get_dispatch(monkeypatch, tmp_data_dirs: dict, dispatch_harness) -> None:
    src = Path(tmp_data_dirs["public_dir"]) / "get_dispatch_hit.txt"
    src.parent.mkdir(parents=True, exist_ok=True)
    src.write_text("get", encoding="utf-8")

    ctx = _make_ctx(scene="group", level=1)
    state = commands.BotState()
    state.last_find[commands.conv_key(ctx)] = [src]
    state.last_find_label[commands.conv_key(ctx)] = "find label"
    filesvc = _make_filesvc_stub()

    monkeypatch.setattr(commands, "_stage_for_napcat", lambda *_args, **_kwargs: ("/bot_data/get.txt", "get.txt", ""))
    send_mock = AsyncMock(return_value=(True, ""))
    monkeypatch.setattr(commands, "_send_file", send_mock)

    async def _noop_warn(*_args, **_kwargs):
        return None

    monkeypatch.setattr(commands, "_warn_large_if_needed", _noop_warn)

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/get 1",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=state,
        handin=Mock(),
        perm=Mock(),
        aisvc=None,
    )

    assert send_mock.await_count == 1
    assert send_mock.await_args.args[3] == "get.txt"
    assert dispatch_harness.messages


@pytest.mark.asyncio
async def test_command_aichat_dispatch(dispatch_harness) -> None:
    ctx = _make_ctx(scene="private_friend", group_id=None, level=1)
    filesvc = _make_filesvc_stub()
    aisvc = _FakeAIService()

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="请解释一下量子纠缠",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    aisvc.chat_with_context.assert_awaited_once()
    assert aisvc.chat_with_context.await_args.args[0] == f"private:{ctx.user_id}"
    model_input = aisvc.chat_with_context.await_args.args[1]
    assert "发言人QQ:" not in model_input
    assert "请解释一下量子纠缠" in model_input
    assert any("fake-ai-reply" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_command_fixed_answer_precedes_private_aichat(dispatch_harness, monkeypatch) -> None:
    ctx = _make_ctx(scene="private_friend", group_id=None, level=1)
    aisvc = _FakeAIService()
    # 固定答案数据（answer.txt）可能被编辑/注释，测试专注分派优先级，不依赖具体数据内容
    monkeypatch.setattr(commands, "_lookup_fixed_answers", lambda _text: ["fixed-answer-reply"])

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="你好",
        filesvc=_make_filesvc_stub(),
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    aisvc.chat_with_context.assert_not_awaited()
    assert any("fixed-answer-reply" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_command_aichat_private_uppercase_c_is_sent_to_kimi_as_plain_text(dispatch_harness) -> None:
    ctx = _make_ctx(scene="private_friend", group_id=None, level=1)
    filesvc = _make_filesvc_stub()
    aisvc = _FakeAIService()

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="C\nhello",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    aisvc.chat_with_context.assert_awaited_once()
    assert aisvc.chat_with_context.await_args.args[0] == f"private:{ctx.user_id}"
    model_input = aisvc.chat_with_context.await_args.args[1]
    assert "发言人QQ:" not in model_input
    assert model_input == "C\nhello"
    assert any("fake-ai-reply" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_group_computer_reply_stays_in_group_and_uses_isolated_admin_context(dispatch_harness, monkeypatch) -> None:
    ctx = _make_ctx(scene="group", group_id=20001, level=3, user_id=10001)
    aisvc = _FakeAIService()
    aisvc.computer_ready = True
    perm = Mock()
    perm.get_level.return_value = 3
    monkeypatch.setattr(commands, "ADMIN_USERS", set())
    monkeypatch.setattr("cooper_bot.core.config.AI_KIMI_ALLOW_GROUP_COMPUTER", False)

    handled = await commands._handle_ai_chat_trigger(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "group"},
        logsvc=_DummyLogService(),
        aisvc=aisvc,
        t="",
        forced_ai_input="打开测试文件",
        perm=perm,
    )

    assert handled is True
    aisvc.chat_with_context.assert_awaited_once()
    assert aisvc.chat_with_context.await_args.kwargs["allow_computer"] is True
    assert aisvc.chat_with_context.await_args.kwargs["actor_user_id"] == ctx.user_id
    assert dispatch_harness.messages[-1]["force_private_user_id"] is None


@pytest.mark.asyncio
async def test_dispatch_slash_command_still_reaches_explicit_command(dispatch_harness, monkeypatch) -> None:
    filesvc = _make_filesvc_stub()
    ctx = _make_ctx(scene="private_friend", group_id=None, level=3, user_id=900001)
    explicit_mock = AsyncMock(return_value=None)
    ai_trigger_mock = AsyncMock(return_value=False)
    plain_mock = AsyncMock(return_value=False)

    monkeypatch.setattr(commands, "_handle_ai_chat_trigger", ai_trigger_mock)
    monkeypatch.setattr(commands, "_handle_plain_text_input", plain_mock)
    monkeypatch.setattr(commands, "_handle_explicit_command", explicit_mock)

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="/ping",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=None,
    )

    ai_trigger_mock.assert_not_awaited()
    plain_mock.assert_not_awaited()
    explicit_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_dispatch_unknown_private_slash_command_reaches_aichat(dispatch_harness) -> None:
    ctx = _make_ctx(scene="private_friend", group_id=None, level=1)
    aisvc = _FakeAIService()

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="/fnd 高数",
        filesvc=_make_filesvc_stub(),
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    aisvc.chat_with_context.assert_awaited_once_with(f"private:{ctx.user_id}", "/fnd 高数", msg_id="", vision_slots=[])
    assert any("fake-ai-reply" in one["text"] for one in dispatch_harness.messages)
    assert not any("未知命令" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_dispatch_unknown_group_slash_command_reaches_aichat_without_mention(dispatch_harness) -> None:
    ctx = _make_ctx(scene="group", group_id=20001, level=1)
    aisvc = _FakeAIService()

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/fnd 高数",
        filesvc=_make_filesvc_stub(),
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    aisvc.chat_with_context.assert_awaited_once()
    assert aisvc.chat_with_context.await_args.args[0] == f"group:{ctx.group_id}"
    assert "/fnd 高数" in aisvc.chat_with_context.await_args.args[1]
    assert any("fake-ai-reply" in one["text"] for one in dispatch_harness.messages)
    assert not any("未知命令" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_dispatch_unknown_guest_slash_command_keeps_fixed_reply(dispatch_harness) -> None:
    ctx = _make_ctx(scene="private_friend", group_id=None, level=0)
    aisvc = _FakeAIService()

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="/fnd 高数",
        filesvc=_make_filesvc_stub(),
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    aisvc.chat_with_context.assert_not_awaited()
    assert any("未知命令：/fnd" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_dispatch_bare_slash_does_not_crash_for_guest(dispatch_harness) -> None:
    ctx = _make_ctx(scene="private_friend", group_id=None, level=0)

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="/",
        filesvc=_make_filesvc_stub(),
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=None,
    )

    assert any("未知命令：/" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_dispatch_private_plain_text_reaches_ai_trigger(dispatch_harness, monkeypatch) -> None:
    filesvc = _make_filesvc_stub()
    ctx = _make_ctx(scene="private_friend", group_id=None, level=3, user_id=900001)
    ai_trigger_mock = AsyncMock(return_value=True)
    plain_mock = AsyncMock(return_value=False)
    explicit_mock = AsyncMock(return_value=None)

    monkeypatch.setattr(commands, "_handle_ai_chat_trigger", ai_trigger_mock)
    monkeypatch.setattr(commands, "_handle_plain_text_input", plain_mock)
    monkeypatch.setattr(commands, "_handle_explicit_command", explicit_mock)

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="请解释一下量子纠缠",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=_FakeAIService(),
    )

    ai_trigger_mock.assert_awaited_once()
    plain_mock.assert_awaited_once()
    assert plain_mock.await_args.kwargs["business_only"] is True
    explicit_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_dispatch_plain_text_still_reaches_plain_text_input(dispatch_harness, monkeypatch) -> None:
    filesvc = _make_filesvc_stub()
    ctx = _make_ctx(scene="private_friend", group_id=None, level=3, user_id=900001)
    ai_trigger_mock = AsyncMock(return_value=False)
    plain_mock = AsyncMock(side_effect=[False, True])
    explicit_mock = AsyncMock(return_value=None)

    monkeypatch.setattr(commands, "_handle_ai_chat_trigger", ai_trigger_mock)
    monkeypatch.setattr(commands, "_handle_plain_text_input", plain_mock)
    monkeypatch.setattr(commands, "_handle_explicit_command", explicit_mock)

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="普通文本输入",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=None,
    )

    ai_trigger_mock.assert_awaited_once()
    assert plain_mock.await_count == 2
    assert plain_mock.await_args_list[0].kwargs["business_only"] is True
    explicit_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_command_private_vs_group_route(dispatch_harness) -> None:
    filesvc = _make_filesvc_stub()
    aisvc = _FakeAIService()

    private_ctx = _make_ctx(scene="private_friend", group_id=None, level=1, user_id=10001)
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=private_ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="普通提问",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    group_ctx = _make_ctx(scene="group", group_id=20001, level=1, user_id=10002)
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=group_ctx,
        evt={
            "self_id": "42",
            "message": [
                {"type": "at", "data": {"qq": "42"}},
                {"type": "text", "data": {"text": " 提问"}},
            ],
        },
        text="提问",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    session_keys = {call.args[0] for call in aisvc.chat_with_context.await_args_list}
    assert f"private:{private_ctx.user_id}" in session_keys
    assert f"group:{group_ctx.group_id}" in session_keys


@pytest.mark.asyncio
async def test_group_aichat_strips_cq_at_and_uses_sender_qq(dispatch_harness) -> None:
    filesvc = _make_filesvc_stub()
    aisvc = _FakeAIService()
    group_ctx = _make_ctx(scene="group", group_id=20001, level=1, user_id=10002)

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=group_ctx,
        evt={
            "self_id": "42",
            "post_type": "message",
            "message_type": "group",
            "message": [
                {"type": "at", "data": {"qq": "42"}},
                {"type": "text", "data": {"text": " 你能看到我吗"}},
            ],
            "raw_message": "[CQ:at,qq=42] 你能看到我吗",
        },
        text="[CQ:at,qq=42] 你能看到我吗",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    aisvc.chat_with_context.assert_awaited_once()
    assert aisvc.chat_with_context.await_args.args[0] == f"group:{group_ctx.group_id}"
    model_input = aisvc.chat_with_context.await_args.args[1]
    assert "发言人QQ:10002" in model_input
    assert "发言人昵称:tester" in model_input
    assert "你能看到我吗" in model_input
    assert "qq=42" not in model_input
    assert any("fake-ai-reply" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_aichat_does_not_automatically_repeat_kimi_request(dispatch_harness) -> None:
    filesvc = _make_filesvc_stub()
    ctx = _make_ctx(scene="private_friend", group_id=None, level=1, user_id=10001)

    aisvc = _FakeAIService()
    aisvc.chat_with_context = AsyncMock(side_effect=["same-output", "same-output"])
    aisvc.chat = AsyncMock(return_value="retry-output")

    state = commands.BotState()
    evt = {"post_type": "message", "message_type": "private", "sub_type": "friend"}
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt=evt,
        text="第一句",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=state,
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt=evt,
        text="第二句",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=state,
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    assert aisvc.chat_with_context.await_count == 2
    aisvc.chat.assert_not_awaited()
    assert sum(one["text"] == "same-output" for one in dispatch_harness.messages) == 2


@pytest.mark.asyncio
async def test_non_aichat_message_is_remembered_for_context(dispatch_harness) -> None:
    from test.unit.test_onebot_message_context import _service, event
    service = _service();service.memory = None
    ctx = _make_ctx(scene="group", group_id=20001, level=1, user_id=10002)
    evt = event(mid="find", user=ctx.user_id, message="/find calculus")
    evt["_chat_ingest_seq"] = service.observe_onebot_event(evt)
    await commands.dispatch(api=SimpleNamespace(), ctx=ctx, evt=evt, text="/find calculus", filesvc=_make_filesvc_stub(), logsvc=_DummyLogService(), state=commands.BotState(), handin=Mock(), perm=Mock(), aisvc=service)
    history = service._load_active_chat_history("group:20001")
    assert len(history) == 1 and history[0]["content"] == "/find calculus"
    assert history[0]["_speaker"]["user_id"] == ctx.user_id


@pytest.mark.asyncio
async def test_non_aichat_auto_reply_is_remembered_for_context(monkeypatch) -> None:
    from test.unit.test_onebot_message_context import _service, event
    from cooper_bot.core.onebot import OneBotAPI
    async def noop(*_args, **_kwargs): return False
    monkeypatch.setattr(commands, "_ensure_group_context_and_schedule_digest", noop)
    monkeypatch.setattr(commands, "_handle_pre_dispatch_state", noop)
    monkeypatch.setattr(commands, "_claim_recent_reply", lambda _: True)
    service = _service();service.memory = None
    ctx = _make_ctx(scene="group", group_id=20001, level=1, user_id=10002)
    evt = event(mid="ping", user=ctx.user_id, message="/ping")
    evt["_chat_ingest_seq"] = service.observe_onebot_event(evt)
    api = OneBotAPI(None, _DummyLogger(), http_base="http://localhost", on_send_confirmed=service.observe_send_ack)
    api._call_http = AsyncMock(return_value={"status": "ok", "retcode": 0, "data": {"message_id": 501}})
    await commands.dispatch(api=api, ctx=ctx, evt=evt, text="/ping", filesvc=_make_filesvc_stub(), logsvc=_DummyLogService(), state=commands.BotState(), handin=Mock(), perm=Mock(), aisvc=service)
    history = service._load_active_chat_history("group:20001")
    assert [row["role"] for row in history] == ["user", "assistant"]
    assert history[-1]["content"] == "pong" and history[-1]["_msg_id"] == "501"
    assert history[-1]["_owner_user_id"] == ctx.user_id


@pytest.mark.asyncio
async def test_aichat_reply_does_not_duplicate_assistant_memory(monkeypatch) -> None:
    async def _noop_group_context(*_args, **_kwargs):
        return None

    async def _noop_pre_state(*_args, **_kwargs):
        return False

    monkeypatch.setattr(commands, "_ensure_group_context_and_schedule_digest", _noop_group_context)
    monkeypatch.setattr(commands, "_handle_pre_dispatch_state", _noop_pre_state)

    filesvc = _make_filesvc_stub()
    aisvc = _FakeAIService()
    ctx = _make_ctx(scene="private_friend", group_id=None, level=1, user_id=10001)

    await commands.dispatch(
        api=SimpleNamespace(send_private_msg=AsyncMock(return_value={"status": "ok", "retcode": 0})),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "private", "sub_type": "friend"},
        text="请解释一下量子纠缠",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=aisvc,
    )

    aisvc.remember_assistant_message.assert_not_called()


@pytest.mark.asyncio
async def test_handin_submit_choice_sends_delayed_reminder(monkeypatch) -> None:
    monkeypatch.setattr(commands, "_HANDIN_SUBMIT_REMINDER_SECONDS", 0.01)
    commands._RECENT_REPLY_KEYS.clear()

    state = commands.BotState()
    ctx = _make_ctx(scene="private_friend", group_id=None, user_id=10031)
    logsvc = _DummyLogService()
    api = SimpleNamespace(send_private_msg=AsyncMock(return_value={"status": "ok", "retcode": 0}))
    state.pending_handin_files[ctx.user_id] = [{"path": "pending.pdf", "name": "pending.pdf", "ts": time.time()}]

    commands._set_pending_handin_submit_choice(api, ctx, logsvc, state, ["task-1"])
    await asyncio.sleep(0.05)

    api.send_private_msg.assert_awaited_once_with(ctx.user_id, commands._HANDIN_SUBMIT_REMINDER_TEXT)
    assert commands._HANDIN_SUBMIT_REMINDER_TEXT in logsvc.out_logs


@pytest.mark.asyncio
async def test_handin_submit_choice_reminder_skips_after_state_clears(monkeypatch) -> None:
    monkeypatch.setattr(commands, "_HANDIN_SUBMIT_REMINDER_SECONDS", 0.01)
    commands._RECENT_REPLY_KEYS.clear()

    state = commands.BotState()
    ctx = _make_ctx(scene="private_friend", group_id=None, user_id=10032)
    logsvc = _DummyLogService()
    api = SimpleNamespace(send_private_msg=AsyncMock(return_value={"status": "ok", "retcode": 0}))
    state.pending_handin_files[ctx.user_id] = [{"path": "pending.pdf", "name": "pending.pdf", "ts": time.time()}]

    commands._set_pending_handin_submit_choice(api, ctx, logsvc, state, ["task-1"])
    state.pending_handin_choose.pop(ctx.user_id, None)
    await asyncio.sleep(0.05)

    api.send_private_msg.assert_not_awaited()


@pytest.mark.asyncio
async def test_private_file_duplicate_content_stays_single_file_mode(dispatch_harness, tmp_project_root: Path) -> None:
    first = tmp_project_root / "Alice_a.pdf"
    second = tmp_project_root / "Alice_b.pdf"
    first.write_bytes(b"same-pending-content")
    second.write_bytes(b"same-pending-content")

    class _FakeHandin:
        def __init__(self) -> None:
            self.paths = [first, second]
            self.idx = 0

        def download_to_inbox(self, *_args, **_kwargs):
            p = self.paths[self.idx]
            self.idx += 1
            return True, f"已收到文件：{p.name}", p

        def list_active_tasks(self):
            return [
                SimpleNamespace(
                    task_id="task-1",
                    name="hw",
                    group_id=20001,
                    deadline_ts=time.time() + 3600,
                    required_suffix="",
                )
            ]

        def find_roster_name_in_filename(self, _filename: str) -> str:
            return "Alice"

    def _file_evt(name: str) -> dict:
        return {
            "message": [
                {
                    "type": "file",
                    "data": {"name": name, "url": "file:///fake", "size": str(first.stat().st_size)},
                }
            ]
        }

    state = commands.BotState()
    ctx = _make_ctx(scene="private_friend", group_id=None, level=1, user_id=10033)
    logsvc = _DummyLogService()
    api = SimpleNamespace()
    handin = _FakeHandin()

    assert await commands._handle_private_file(api, ctx, _file_evt("Alice_a.pdf"), logsvc, state, handin) is True
    assert await commands._handle_private_file(api, ctx, _file_evt("Alice_b.pdf"), logsvc, state, handin) is True

    q = state.pending_handin_files.get(ctx.user_id) or []
    assert len(q) == 1
    assert q[0]["name"] == "Alice_a.pdf"
    assert second.exists() is False
    assert state.pending_handin_wait_done.get(ctx.user_id) is None
    assert "不进入多文件提交模式" in "\n".join(m["text"] for m in dispatch_harness.messages)


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmed", [True, False])
async def test_link_digest_reply_is_remembered_in_aichat_context(monkeypatch, confirmed) -> None:
    from test.unit.test_onebot_message_context import _service, event
    from cooper_bot.core.onebot import OneBotAPI
    async def noop(*_args, **_kwargs): return False
    monkeypatch.setattr(commands, "_handle_pre_dispatch_state", noop)
    monkeypatch.setattr(commands, "_claim_recent_reply", lambda _: True)
    service = _service();service.memory = None
    service.extract_notice_url_head = AsyncMock(return_value="preview text")
    service.classify_notice = AsyncMock(return_value=True)
    service.reason_notice = AsyncMock(return_value="digest-reply")
    service.sanitize_reasoner_output = lambda text: str(text)
    service.is_notice_silent = lambda _: False
    service.deepseek_api_key = "test-only"
    service.deepseek_base_url = "https://model.example.invalid"
    ctx = _make_ctx(scene="group", group_id=20001, level=1, user_id=10002)
    text = "https://example.com/notice"
    evt = event(mid="link", user=ctx.user_id, message=text)
    evt["_chat_ingest_seq"] = service.observe_onebot_event(evt)
    api = OneBotAPI(None, _DummyLogger(), http_base="http://localhost", on_send_confirmed=service.observe_send_ack)
    api._call_http = AsyncMock(return_value={"status": "ok", "retcode": 0, "data": {"message_id": 502}} if confirmed else None)
    await commands.dispatch(api=api, ctx=ctx, evt=evt, text=text, filesvc=_make_filesvc_stub(), logsvc=_DummyLogService(), state=commands.BotState(), handin=Mock(), perm=Mock(), aisvc=service)
    await asyncio.sleep(0.05)
    history = service._load_active_chat_history("group:20001")
    assert len(history) == (2 if confirmed else 1)
    assert history[0]["content"] == text and history[0]["_msg_id"] == "link"
    if confirmed:
        assert history[1]["role"] == "assistant" and history[1]["_msg_id"] == "502"
        assert history[1]["content"] == "digest-reply"
    api._call_http.assert_awaited_once()


@pytest.mark.asyncio
async def test_command_admin_only_route(dispatch_harness) -> None:
    filesvc = _make_filesvc_stub()
    handin = Mock()

    non_admin_ctx = _make_ctx(scene="group", level=1)
    perm_denied = Mock()
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=non_admin_ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/level 10002 2",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=handin,
        perm=perm_denied,
        aisvc=None,
    )
    perm_denied.set_level.assert_not_called()
    assert any("/level" in one["text"] for one in dispatch_harness.messages)

    admin_ctx = _make_ctx(scene="group", level=3, user_id=900001)
    perm_allowed = Mock()
    perm_allowed.get_level.return_value = 2
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=admin_ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/level 10002 2",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=handin,
        perm=perm_allowed,
        aisvc=None,
    )
    perm_allowed.set_level.assert_called_once_with(10002, 2)


@pytest.mark.asyncio
async def test_command_handin_dispatch(monkeypatch, dispatch_harness) -> None:
    filesvc = _make_filesvc_stub()
    handin = Mock()
    handin.create_task.return_value = (True, "task-created")
    monkeypatch.setattr(commands, "parse_mmdd_hhmm", lambda _s, _now: 1700000000.0)

    ctx = _make_ctx(scene="group", level=2, group_id=20001, user_id=10001)
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/handin hw1 1.1 10:00",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=handin,
        perm=Mock(),
        aisvc=None,
    )

    handin.create_task.assert_called_once()
    args = handin.create_task.call_args.args
    assert args[0] == ctx.group_id
    assert args[1] == ctx.user_id
    assert args[2] == "hw1"
    assert args[3] == []
    assert args[4] == 1700000000.0
    assert any("task-created" in one["text"] for one in dispatch_harness.messages)


@pytest.mark.asyncio
async def test_command_handinstat_level_two_lists_only_owned_tasks(dispatch_harness) -> None:
    now = time.time()
    own = _FakeHandinTask(task_id="own", group_id=20001, creator_id=10001, name="own-task", deadline_ts=now + 2000)
    other = _FakeHandinTask(task_id="other", group_id=20001, creator_id=10002, name="other-task", deadline_ts=now + 1000)
    handin = _make_handin_management_stub([own, other])
    state = commands.BotState()

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=_make_ctx(scene="private", level=2, user_id=10001, group_id=None),
        evt={"post_type": "message", "message_type": "private"},
        text="/handinstat",
        filesvc=_make_filesvc_stub(),
        logsvc=_DummyLogService(),
        state=state,
        handin=handin,
        perm=Mock(),
        aisvc=None,
    )

    assert state.pending_handin_choose[10001]["task_ids"] == ["own"]
    assert "own-task" in dispatch_harness.messages[-1]["text"]
    assert "other-task" not in dispatch_harness.messages[-1]["text"]


@pytest.mark.asyncio
@pytest.mark.parametrize(("command", "mode"), [("/handincheck", "check"), ("/handinget", "getzip")])
async def test_command_handin_management_admin_lists_all_tasks(command, mode, dispatch_harness) -> None:
    now = time.time()
    own = _FakeHandinTask(task_id="own", group_id=20001, creator_id=10001, name="own-task", deadline_ts=now + 2000)
    other = _FakeHandinTask(task_id="other", group_id=20002, creator_id=10002, name="other-task", deadline_ts=now + 1000)
    handin = _make_handin_management_stub([own, other])
    state = commands.BotState()

    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=_make_ctx(scene="private", level=3, user_id=10001, group_id=None),
        evt={"post_type": "message", "message_type": "private"},
        text=command,
        filesvc=_make_filesvc_stub(),
        logsvc=_DummyLogService(),
        state=state,
        handin=handin,
        perm=Mock(),
        aisvc=None,
    )

    assert state.pending_handin_choose[10001]["mode"] == mode
    assert set(state.pending_handin_choose[10001]["task_ids"]) == {"own", "other"}
    assert "全部提交任务列表" in dispatch_harness.messages[-1]["text"]
    assert "own-task" in dispatch_harness.messages[-1]["text"]
    assert "other-task" in dispatch_harness.messages[-1]["text"]


@pytest.mark.asyncio
async def test_command_chandin_level_two_filters_tasks_but_admin_can_cancel_any(dispatch_harness) -> None:
    now = time.time()
    own = _FakeHandinTask(task_id="own", group_id=20001, creator_id=10001, name="own-task", deadline_ts=now + 2000)
    other = _FakeHandinTask(task_id="other", group_id=20001, creator_id=10002, name="other-task", deadline_ts=now + 1000)
    handin = _make_handin_management_stub([own, other])

    level_two_state = commands.BotState()
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=_make_ctx(scene="group", level=2, user_id=10001, group_id=20001),
        evt={"post_type": "message", "message_type": "group"},
        text="/chandin",
        filesvc=_make_filesvc_stub(),
        logsvc=_DummyLogService(),
        state=level_two_state,
        handin=handin,
        perm=Mock(),
        aisvc=None,
    )
    assert level_two_state.pending_handin_choose[10001]["task_ids"] == ["own"]
    assert "other-task" not in dispatch_harness.messages[-1]["text"]

    admin_ctx = _make_ctx(scene="group", level=3, user_id=10001, group_id=20001)
    admin_state = commands.BotState()
    await commands.dispatch(
        api=SimpleNamespace(),
        ctx=admin_ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/chandin",
        filesvc=_make_filesvc_stub(),
        logsvc=_DummyLogService(),
        state=admin_state,
        handin=handin,
        perm=Mock(),
        aisvc=None,
    )
    assert admin_state.pending_handin_choose[10001]["task_ids"] == ["other", "own"]
    assert "管理员可取消任意提交任务" in dispatch_harness.messages[-1]["text"]

    handled = await commands._handle_cancel_number_choice(
        SimpleNamespace(),
        admin_ctx,
        "1",
        _DummyLogService(),
        admin_state,
        handin,
    )
    assert handled is True
    handin.cancel_task.assert_called_once_with("other", 10001)


@pytest.mark.asyncio
async def test_private_handin_choice_rechecks_level_two_permission(dispatch_harness) -> None:
    now = time.time()
    other = _FakeHandinTask(task_id="other", group_id=20001, creator_id=10002, name="other-task", deadline_ts=now + 1000)
    handin = _make_handin_management_stub([other])
    handin.compute_missing = Mock()
    state = commands.BotState()
    state.pending_handin_choose[10001] = {"mode": "status", "task_ids": ["other"], "ts": now}

    handled = await commands._handle_private_number_choice(
        SimpleNamespace(),
        _make_ctx(scene="private", level=2, user_id=10001, group_id=None),
        "1",
        _DummyLogService(),
        state,
        handin,
        _make_filesvc_stub(),
    )

    assert handled is True
    handin.compute_missing.assert_not_called()
    assert 10001 not in state.pending_handin_choose
    assert "权限不足" in dispatch_harness.messages[-1]["text"]


@pytest.mark.asyncio
async def test_command_autoat_dispatch_sends_single_group_message(dispatch_harness) -> None:
    filesvc = _make_filesvc_stub()
    api = SimpleNamespace(
        send_group_msg=AsyncMock(return_value={"status": "ok", "retcode": 0}),
        get_group_member_list=AsyncMock(
            return_value={
                "status": "ok",
                "retcode": 0,
                "data": [
                    {"user_id": 10001},
                    {"user_id": 10002},
                    {"user_id": 10003},
                ],
            }
        ),
    )

    ctx = _make_ctx(scene="group", level=2, group_id=20001, user_id=10001)
    logsvc = _DummyLogService()
    await commands.dispatch(
        api=api,
        ctx=ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/autoat",
        filesvc=filesvc,
        logsvc=logsvc,
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=None,
    )

    api.get_group_member_list.assert_awaited_once_with(20001)
    api.send_group_msg.assert_awaited_once_with(
        20001,
        "[CQ:at,qq=10001] [CQ:at,qq=10002] [CQ:at,qq=10003]",
    )
    assert dispatch_harness.messages == []
    assert logsvc.out_logs == ["[CQ:at,qq=10001] [CQ:at,qq=10002] [CQ:at,qq=10003]"]


@pytest.mark.asyncio
async def test_command_autoat_requires_level_two(dispatch_harness) -> None:
    filesvc = _make_filesvc_stub()
    api = SimpleNamespace(
        send_group_msg=AsyncMock(return_value={"status": "ok", "retcode": 0}),
        get_group_member_list=AsyncMock(),
    )

    ctx = _make_ctx(scene="group", level=1, group_id=20001, user_id=10001)
    await commands.dispatch(
        api=api,
        ctx=ctx,
        evt={"post_type": "message", "message_type": "group"},
        text="/autoat",
        filesvc=filesvc,
        logsvc=_DummyLogService(),
        state=commands.BotState(),
        handin=Mock(),
        perm=Mock(),
        aisvc=None,
    )

    api.get_group_member_list.assert_not_awaited()
    api.send_group_msg.assert_not_awaited()
    assert any("/autoat" in one["text"] for one in dispatch_harness.messages)
