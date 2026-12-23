"""In this module are tests for the Motivational definitions."""

from sharkninja.third_party_logistics.families.motivational import (
    definitions,
)


def test_defs_carry_both_reports_automation() -> None:
    """Tests each report has its job, sensor and backstop schedule."""
    defs = definitions.defs
    jobs = {job.name for job in defs.jobs or []}
    sensors = {sensor.name for sensor in defs.sensors or []}
    schedules = {schedule.name for schedule in defs.schedules or []}

    for report in ("cyclecount", "inventory"):
        identifier = f"motivational_{report}_migrated"
        assert f"third_party_logistics_{identifier}" in jobs
        assert identifier in sensors
        assert f"{identifier}_additional_schedule" in schedules
