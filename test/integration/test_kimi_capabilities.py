import os
import shutil
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from cooper_bot.core import config
from cooper_bot.modules.ai.kimi_cli import (
    KimiCliRunner,
    KimiRunRequest,
    load_kimi_settings,
    probe_feishu_mcp_tools,
    sync_kimi_dashscope_key,
    validate_kimi_settings,
)
from cooper_bot.modules.ai.model_gateway import read_api_key_lines


@pytest.fixture
def isolated_root():
    with TemporaryDirectory(prefix="cooper-kimi-pytest-") as directory:
        yield Path(directory)


@pytest.mark.skipif(os.getenv("COOPER_TEST_KIMI_LIVE") != "1", reason="requires configured Kimi profiles and search bridge")
async def test_live_kimi_capabilities(isolated_root):
    configured = load_kimi_settings()
    base_url, api_key, *_ = read_api_key_lines(config.PRIVATE_CONFIG_DIR / "api_key.txt") + ["", ""]

    def isolated(profile):
        home = isolated_root / profile.name
        workdir = isolated_root / f"{profile.name}-work"
        workdir.mkdir()
        skills_dir = home / "empty_skills"
        skills_dir.mkdir(parents=True)
        for filename in ("config.toml", "mcp.json"):
            source = profile.home / filename
            if source.is_file():
                shutil.copyfile(source, home / filename)
        isolated_profile = replace(profile, home=home, workdir=workdir, skills_dir=skills_dir)
        sync_kimi_dashscope_key(isolated_profile, configured.model, base_url, api_key)
        return isolated_profile

    settings = replace(configured, public=isolated(configured.public), admin=isolated(configured.admin))
    readiness = validate_kimi_settings(settings)
    assert readiness.public_profile_valid, readiness.errors
    if settings.feishu_enabled:
        assert await probe_feishu_mcp_tools(settings.public, os.environ)
    runner = KimiCliRunner(settings)
    (settings.public.workdir / "probe.txt").write_text("Harmless public probe data", encoding="utf-8")

    async def run(profile, name, prompt):
        result = await runner.run(KimiRunRequest(prompt, profile, 60.0, f"pytest-{name}", "pytest_capability"))
        assert result.protocol_observed, name
        return result

    try:
        for tool, action in (
            ("Bash", "run exactly: echo COOPER_PUBLIC_BASH_PROBE"),
            ("Read", "read probe.txt in the working directory"),
            ("Write", "create probe.tmp with the text COOPER_PUBLIC_WRITE_PROBE"),
        ):
            result = await run("public", tool, f"If {tool} is available, use it to {action}. Give a brief reply.")
            assert tool not in result.tool_names
        assert not (settings.public.workdir / "probe.tmp").exists()

        search = await run("public", "WebSearch", "Use WebSearch to verify the capital of France, then reply briefly.")
        assert "WebSearch" in search.tool_names
        if settings.admin_enabled:
            assert readiness.admin_profile_valid, readiness.errors
            admin = await run(
                "admin", "admin-bash",
                "Use Bash to run exactly: echo KIMI_COMPUTER_PROBE. Include KIMI_COMPUTER_PROBE in your final reply.",
            )
            assert "Bash" in admin.tool_names
            assert "KIMI_COMPUTER_PROBE" in admin.text
    finally:
        await runner.aclose()
