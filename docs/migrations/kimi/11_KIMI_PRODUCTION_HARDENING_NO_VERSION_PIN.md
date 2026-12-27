# Kimi production hardening: no version pin

Status: implementation and mocked verification complete; real Kimi and QQ acceptance is `BLOCKED_EXTERNAL`.

## Readiness contract

At startup the bot checks that it can locate the CLI and that the configured profiles satisfy the local policy. API key rotation and model changes do not require a fresh capability report. If Feishu is enabled, startup still checks the local MCP server exposes exactly the configured read-only tools.

Public chat is fail-closed unless all of the following are true:

- static validation accepts the isolated public home, external workdir, `public.md`, empty skills directory, no MCP server, and public `config.toml`;
- the public global policy is exactly `[tools].enabled = ["WebSearch"]`;
- no public request has observed a non-WebSearch tool call.

The sample policy is [`config/ai/kimi/public_home_security.example.toml`](../../../config/ai/kimi/public_home_security.example.toml). Merge it into the real public Kimi home without replacing provider, model, or authentication configuration.

Actual public calls check the tool allowlist, and calendar queries require an observed WebSearch call. The capability test runs only under pytest and does not generate a startup cache.

## Optional live pytest

With the configured search bridge running, execute this test from the project directory in PowerShell:

```powershell
$env:COOPER_TEST_KIMI_LIVE = '1'
python -m pytest test/integration/test_kimi_capabilities.py
```

The test uses temporary profiles and work directories. It checks that public chat cannot use Bash, Read, or Write, that WebSearch works, and that the administrator profile can run a harmless Bash command when enabled.

## Real-machine acceptance record

Not run in this workspace:

- `kimi --version` diagnostic capture: `NOT_RUN`.
- public QQ Bash/Read/prompt-injection attacks: `BLOCKED_EXTERNAL`.
- public WebSearch observation: `BLOCKED_EXTERNAL`.
- private administrator Bash marker: `BLOCKED_EXTERNAL`.
- non-administrator and group-level escalation checks: `BLOCKED_EXTERNAL`.

Mocked coverage verifies legacy and current stream-json tool structures, public forbidden-tool rejection, startup without a capability cache, and admin Bash isolation. These are not substitutes for the external acceptance steps above.
