from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from cooper_bot.commands import is_known_explicit_command
import cooper_bot.commands.commands as commands
from cooper_bot.modules.wechat_mp.command import parse_wechat_command


@pytest.mark.parametrize("message, expected", [
    ([{"type": "text", "data": {"text": "/wechat"}}], ""),
    ([{"type": "reply", "data": {"id": "x"}}, {"type": "at", "data": {"qq": "2"}},
      {"type": "text", "data": {"text": " /wechat "}}], ""),
    ([{"type": "text", "data": {"text": "／WECHAT"}}], ""),
    ([{"type": "text", "data": {"text": "/wechat extra"}}], "extra"),
])
def test_parse_command_ignores_quote_and_auto_at(message, expected):
    assert parse_wechat_command({"message": message}) == expected


def test_parse_command_does_not_trigger_on_quoted_or_chat_text():
    assert parse_wechat_command({"message": [{"type": "text", "data": {"text": "快讯 /wechat"}}]}) is None
    assert parse_wechat_command({"message": [{"type": "text", "data": {"text": "/wechatx"}}]}) is None
    assert is_known_explicit_command("/wechat") and is_known_explicit_command("／wechat")


class _Log:
    def __init__(self):
        self.records = []

    def info(self, text):
        self.records.append(text)

    def warning(self, text):
        self.records.append(text)

    def exception(self, text):
        self.records.append(text)


class _LogService:
    def __init__(self):
        self.log = _Log()
        self.out = []

    def log_in(self, ctx, text):
        pass

    def log_out(self, ctx, text):
        self.out.append(text)


@pytest.mark.asyncio
async def test_dispatch_sends_wechat_to_service_and_never_to_chat(monkeypatch):
    async def no_op(*args, **kwargs):
        return None

    async def pre_state(*args, **kwargs):
        return False

    sent = []

    async def fake_reply(api, ctx, text, logsvc, **_):
        sent.append(text)

    monkeypatch.setattr(commands, "_ensure_group_context_and_schedule_digest", no_op)
    monkeypatch.setattr(commands, "_handle_pre_dispatch_state", pre_state)
    monkeypatch.setattr(commands, "reply", fake_reply)
    service = SimpleNamespace(handle_command=AsyncMock())
    ai = SimpleNamespace(chat_with_context=AsyncMock(), chat=AsyncMock())
    evt = {
        "post_type": "message", "message_type": "group", "message_id": "m", "self_id": 2,
        "group_id": 9, "user_id": 8,
        "message": [
            {"type": "reply", "data": {"id": "f"}}, {"type": "at", "data": {"qq": "2"}},
            {"type": "text", "data": {"text": "/wechat"}},
        ],
    }
    ctx = SimpleNamespace(scene="group", group_id=9, user_id=8, nickname="n", card="", level=2)
    await commands.dispatch(
        api=SimpleNamespace(), ctx=ctx, evt=evt, text="/wechat", filesvc=SimpleNamespace(),
        logsvc=_LogService(), state=commands.BotState(), handin=SimpleNamespace(),
        perm=SimpleNamespace(get_level=lambda *_: 2), aisvc=ai, wechat_drafts=service,
    )
    service.handle_command.assert_awaited_once()
    assert service.handle_command.await_args.args[3] == ""
    assert not ai.chat_with_context.called and not ai.chat.called
    assert not sent


@pytest.mark.asyncio
async def test_disabled_wechat_command_does_not_fall_back_to_ai_or_unknown_command(monkeypatch):
    async def no_op(*args, **kwargs):
        return None

    async def pre_state(*args, **kwargs):
        return False

    sent = []

    async def fake_reply(api, ctx, text, logsvc, **_):
        sent.append(text)

    monkeypatch.setattr(commands, "_ensure_group_context_and_schedule_digest", no_op)
    monkeypatch.setattr(commands, "_handle_pre_dispatch_state", pre_state)
    monkeypatch.setattr(commands, "reply", fake_reply)
    ai = SimpleNamespace(chat_with_context=AsyncMock(), chat=AsyncMock())
    evt = {"post_type": "message", "message_type": "group", "message_id": "m",
           "self_id": 2, "group_id": 9, "user_id": 8,
           "message": [{"type": "text", "data": {"text": "/wechat"}}]}
    ctx = SimpleNamespace(scene="group", group_id=9, user_id=8, nickname="n", card="", level=2)
    await commands.dispatch(
        api=SimpleNamespace(), ctx=ctx, evt=evt, text="/wechat", filesvc=SimpleNamespace(),
        logsvc=_LogService(), state=commands.BotState(), handin=SimpleNamespace(),
        perm=SimpleNamespace(get_level=lambda *_: 2), aisvc=ai, wechat_drafts=None,
    )
    assert sent == ["公众号快讯功能未启用或配置不完整。"]
    assert not ai.chat_with_context.called and not ai.chat.called
