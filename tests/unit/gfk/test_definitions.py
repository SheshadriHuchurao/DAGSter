"""Unit tests for sharkninja.gfk.definitions."""

from __future__ import annotations

import pathlib
from typing import cast

import dagster
from sharkninja.gfk import _constants, definitions


def _definitions_source() -> str:
    """Return the source text of sharkninja.gfk.definitions.py."""
    path = pathlib.Path("sharkninja/gfk/definitions.py")
    return path.read_text(encoding="utf-8")


def test_definitions_file_exists() -> None:
    """definitions.py should exist in the expected package path."""
    path = pathlib.Path("sharkninja/gfk/definitions.py")
    assert path.exists()


def test_definitions_declares_defs_symbol() -> None:
    """definitions.py should declare a top-level `defs` object."""
    text = _definitions_source()
    assert "defs" in text


def test_definitions_mentions_weekly_and_monthly_assets() -> None:
    """definitions.py should reference weekly and monthly assets/jobs/schedules."""
    text = _definitions_source()
    assert "weekly" in text.lower()
    assert "monthly" in text.lower()


def test_definitions_mentions_gfk_report_resource() -> None:
    """definitions.py should configure the gfk_report resource."""
    text = _definitions_source()
    assert "gfk_report" in text


def test_monthly_schedule_runs_daily() -> None:
    """The monthly job schedule should fire daily at 01:00 UTC."""
    monthly_schedules = [
        cast(dagster.ScheduleDefinition, schedule)
        for schedule in (definitions.defs.schedules or [])
        if schedule.name.startswith("gfk_monthly_")
    ]

    assert monthly_schedules
    for schedule in monthly_schedules:
        assert schedule.cron_schedule == "0 1 * * *"


def test_monthly_report_list_is_nonempty() -> None:
    """MONTHLY_REPORT_LIST should contain at least one report configuration."""
    assert len(list(_constants.MONTHLY_REPORT_LIST)) > 0


def test_monthly_report_list_contains_scandinavia_reports() -> None:
    """MONTHLY_REPORT_LIST should include both Scandinavia brand and item reports."""
    report_ids = {r["report_id"] for r in _constants.MONTHLY_REPORT_LIST}
    assert 5599450 in report_ids, "Scandinavia brand report (5599450) missing"
    assert 5599440 in report_ids, "Scandinavia item report (5599440) missing"

    ska_brand = next(
        r for r in _constants.MONTHLY_REPORT_LIST if r["report_id"] == 5599450
    )
    ska_item = next(
        r for r in _constants.MONTHLY_REPORT_LIST if r["report_id"] == 5599440
    )

    assert ska_brand["data_key"] == "BRAND"
    assert ska_item["data_key"] == "ITEM"
