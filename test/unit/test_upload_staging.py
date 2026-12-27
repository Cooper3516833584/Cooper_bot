import json
import time
from types import SimpleNamespace

import pytest

from cooper_bot.commands import commands
from cooper_bot.modules.files import upload_staging


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [True, False, None])
async def test_send_controls_expiry_for_staged_copy_and_group_mirror(outcome, monkeypatch, tmp_path):
    group_dir, private_dir = tmp_path / "group", tmp_path / "private"
    monkeypatch.setattr(commands, "UPLOAD_GROUP_HOST_DIR", group_dir)
    monkeypatch.setattr(commands, "UPLOAD_PRIVATE_HOST_DIR", private_dir)
    src = tmp_path / "原始文件.pdf"
    src.write_bytes(b"file")
    ctx = SimpleNamespace(scene="group", group_id=2, user_id=1)
    cpath, name, detail = commands._stage_for_napcat(ctx, src)
    assert name == src.name and detail == ""
    assert cpath
    copy_name = cpath.rsplit("/", 1)[1]
    group_copy, private_copy = group_dir / copy_name, private_dir / copy_name
    assert group_copy.is_file() and private_copy.is_file()
    assert upload_staging.reap(group_dir, private_dir, now=time.time() + 48 * 3600) == 0

    async def upload(*args):
        return outcome, ""

    monkeypatch.setattr(commands, "_upload_staged_file", upload)
    assert await commands._send_file(None, ctx, cpath, name) == (outcome, "")
    marker = group_dir / ".cooper-upload-jobs" / (copy_name + ".json")
    lease = json.loads(marker.read_text(encoding="utf-8"))
    now = time.time()
    if outcome is None:
        assert lease["status"] == "unknown"
        assert upload_staging.reap(group_dir, private_dir, now=now + 3600) == 0
    else:
        assert lease["status"] == ("confirmed" if outcome else "failed")
        assert upload_staging.reap(group_dir, private_dir, now=now + 60) == 0
    assert upload_staging.reap(group_dir, private_dir, now=lease["expires"] + 1) == 1
    assert src.is_file() and not group_copy.exists() and not private_copy.exists()


def test_crash_marker_can_expire_and_untracked_files_are_ignored(tmp_path):
    group_dir, private_dir = tmp_path / "group", tmp_path / "private"
    group_dir.mkdir()
    private_dir.mkdir()
    previous = group_dir / "previous_0011223344.pdf"
    previous.write_bytes(b"old upload")
    name = "stopped_0011223345.pdf"
    src = group_dir / name
    src.write_bytes(b"stopped upload")
    markers = group_dir / ".cooper-upload-jobs"
    markers.mkdir()
    (markers / (name + ".json")).write_text('{"status":"uploading","expires":100}', encoding="utf-8")
    assert upload_staging.reap(group_dir, private_dir, now=101) == 1
    assert previous.exists()
    assert not src.exists()
