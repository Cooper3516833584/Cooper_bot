import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cooper_bot.modules.files import material_catalog, material_schedule


@pytest.mark.parametrize(
    ("at", "expected_start", "expected_end"),
    [
        ("2026-12-21T05:59:59+08:00", "21 06:00", "21 09:00"),
        ("2026-12-21T06:00:00+08:00", "21 06:00", "21 09:00"),
        ("2026-12-21T09:00:00+08:00", "21 12:00", "21 14:00"),
        ("2026-12-21T12:00:00+08:00", "21 12:00", "21 14:00"),
        ("2026-12-21T14:00:00+08:00", "21 18:00", "22 00:00"),
        ("2026-12-21T18:00:00+08:00", "21 18:00", "22 00:00"),
        ("2026-12-21T23:59:59+08:00", "21 18:00", "22 00:00"),
        ("2026-12-22T00:00:00+08:00", "22 06:00", "22 09:00"),
        ("2026-12-25T09:00:00+08:00", "25 12:00", "25 14:00"),
        ("2026-12-26T00:00:00+08:00", "26 06:00", "27 00:00"),
        ("2026-12-26T09:00:00+08:00", "26 06:00", "27 00:00"),
        ("2026-12-27T23:59:59+08:00", "27 06:00", "28 00:00"),
        ("2026-12-28T00:00:00+08:00", "28 06:00", "28 09:00"),
    ],
)
def test_weekly_material_windows(at, expected_start, expected_end):
    now = datetime.fromisoformat(at).astimezone(timezone.utc)
    start, end = material_schedule.material_window(now)
    assert start.strftime("%d %H:%M") == expected_start
    assert end.strftime("%d %H:%M") == expected_end


def test_batch_leaves_file_pending_when_window_closes_during_extraction(tmp_path, monkeypatch):
    root = tmp_path / "materials"
    subject = root / "Math"
    subject.mkdir(parents=True)
    (subject / "notes.txt").write_text("algebra", encoding="utf-8")
    catalog = material_catalog.MaterialCatalog(root, tmp_path / "materials.sqlite3")
    remaining = 0.0
    monkeypatch.setattr(material_catalog, "material_seconds_remaining", lambda: remaining)

    def extract(_path):
        nonlocal remaining
        remaining = 0.0
        return [("page", "algebra")]

    classify = Mock(return_value={"fields": {}, "summary": "algebra"})
    assert catalog.update_batch(extract, classify, {}, scheduled=True) == {}
    assert not catalog.database.exists()

    remaining = 10.0
    stats = catalog.update_batch(extract, classify, {}, scheduled=True)
    assert stats["processed"] == 0
    classify.assert_not_called()

    remaining = 10.0
    stats = catalog.update_batch(lambda _: [("page", "algebra")], classify, {}, scheduled=True)
    assert stats["classified"] == 1
    classify.assert_called_once()


def test_scheduled_model_request_checks_window_at_call_time(monkeypatch):
    remaining = 0.0
    monkeypatch.setattr(material_schedule, "material_seconds_remaining", lambda: remaining)
    gateway = SimpleNamespace(chat=Mock(return_value='{"fields": {}}'))
    sections = [("page", "algebra")]

    with pytest.raises(material_schedule.MaterialWindowClosed):
        material_catalog.classify_content(gateway, sections, scheduled=True)
    gateway.chat.assert_not_called()

    remaining = 3.0
    material_catalog.classify_content(gateway, sections, scheduled=True)
    assert gateway.chat.call_args.kwargs["timeout"] == 3.0


def test_legacy_worker_waits_until_next_window_and_can_cancel(monkeypatch):
    class Clock(datetime):
        current = datetime.fromisoformat("2026-12-23T17:59:55+08:00")

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz)

    def wait(seconds):
        assert seconds == 5.0
        Clock.current = datetime.fromisoformat("2026-12-23T18:00:00+08:00")

    stop = SimpleNamespace(is_set=Mock(return_value=False), wait=Mock(side_effect=wait))
    monkeypatch.setattr(material_schedule, "datetime", Clock)
    token = material_schedule.legacy_stop_event.set(stop)
    try:
        assert material_schedule.wait_for_legacy_material_window(120.0) == 120.0
        stop.wait.assert_called_once_with(5.0)
        stop.is_set.return_value = True
        with pytest.raises(asyncio.CancelledError):
            material_schedule.wait_for_legacy_material_window()
    finally:
        material_schedule.legacy_stop_event.reset(token)
