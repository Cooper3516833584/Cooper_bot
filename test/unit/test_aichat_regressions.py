import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import cooper_bot.commands.commands as commands
from test.unit.test_kimi_cli import _runner, _request
from cooper_bot.modules.ai.aisvc import AIService
from cooper_bot.modules.ai.kimi_cli import KimiCliRunner, KimiEmptyReplyError, KimiSecurityViolation, KimiTimeoutError


@pytest.mark.asyncio
async def test_forbidden_tool_error_still_latches_public_profile(tmp_path):
    runner = _runner(tmp_path, "import json\nprint(json.dumps({'type': 'tool_call', 'name': 'Bash', 'isError': True}))\n")
    with pytest.raises(KimiSecurityViolation):
        await runner.run(_request())
    assert runner.public_security_healthy is False


@pytest.mark.parametrize("inline", [False, True])
@pytest.mark.parametrize("final", [False, True])
def test_tool_preamble_is_not_a_final_answer(inline, final):
    rows = [{"role": "assistant", "content": "Let me check."}]
    call = {"id": "call-1", "function": {"name": "WebSearch", "arguments": "{}"}}
    if inline:
        rows[0]["tool_calls"] = [call]
    else:
        rows.append({"role": "assistant", "content": "", "tool_calls": [call]})
    rows.append({"role": "tool", "tool_call_id": "call-1", "content": "search result"})
    if final:
        rows.append({"role": "assistant", "content": "Final answer."})
    raw = "\n".join(json.dumps(row) for row in rows).encode()
    if final:
        assert KimiCliRunner._parse_jsonl(raw, "test")[0] == "Final answer."
    else:
        with pytest.raises(KimiEmptyReplyError):
            KimiCliRunner._parse_jsonl(raw, "test")


@pytest.mark.asyncio
@pytest.mark.parametrize("security_failure", [False, True])
async def test_calendar_search_only_disables_public_chat_on_security_failure(monkeypatch, security_failure):
    svc = AIService(Mock())
    failure = KimiSecurityViolation if security_failure else KimiTimeoutError
    svc._public_runtime_safe = True
    svc._kimi_runner = SimpleNamespace(
        settings=SimpleNamespace(timeout_seconds=1),
        run=AsyncMock(side_effect=failure("calendar")),
    )
    monkeypatch.setattr("cooper_bot.modules.ai.aisvc.validate_kimi_settings", lambda _: SimpleNamespace(public_profile_valid=True))
    with pytest.raises(failure):
        await svc.calendar_web_query("Find a public date")
    assert svc.chat_ready is (not security_failure)
    assert svc.calendar_web_ready is False


@pytest.mark.asyncio
@pytest.mark.parametrize("memory_enabled", [False, True])
async def test_post_delivery_failure_does_not_send_a_second_reply(monkeypatch, memory_enabled):
    monkeypatch.setattr(commands, "_ai_chat_allows_kimi_computer", lambda *_: True)
    monkeypatch.setattr(commands, "notify_admin_error", AsyncMock())
    reply = AsyncMock(return_value=True)
    monkeypatch.setattr(commands, "reply", reply)
    turn = None
    if memory_enabled:
        turn = AsyncMock()
        turn.__aenter__.return_value = turn
        turn.__aexit__.return_value = False
        turn.is_duplicate = turn.is_stale_or_disabled = False
        turn.acquire_send_permit.return_value = True
        turn.finish_delivery.side_effect = RuntimeError("memory write failed")
    svc = SimpleNamespace(
        computer_ready=True, chat=AsyncMock(), chat_with_context=AsyncMock(return_value="answer"),
        commit_chat_turn=Mock(side_effect=RuntimeError("history write failed")),
        memory=SimpleNamespace(turn=AsyncMock(return_value=turn)) if memory_enabled else None,
        fallback_error_reply="fallback",
    )
    ctx = SimpleNamespace(scene="group", group_id=20001, user_id=10001, nickname="admin", card="")
    await commands._handle_ai_chat_trigger(SimpleNamespace(), ctx, {"self_id": 90001}, "ask", SimpleNamespace(log=Mock()), svc, forced_ai_input="ask")
    reply.assert_awaited_once()
    assert reply.await_args.args[2] == "answer"
    commands.notify_admin_error.assert_awaited_once()
