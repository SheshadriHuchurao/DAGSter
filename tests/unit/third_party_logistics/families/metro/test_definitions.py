"""In this module are tests for the Metro definitions."""

from sharkninja.third_party_logistics.families import FAMILY_DEFINITIONS
from sharkninja.third_party_logistics.families.metro import definitions


def test_defs_carry_every_reports_automation() -> None:
    """Tests each report has its job, sensor and backstop schedule."""
    defs = definitions.defs
    jobs = {job.name for job in defs.jobs or []}
    sensors = {sensor.name for sensor in defs.sensors or []}
    schedules = {schedule.name for schedule in defs.schedules or []}

    for report in ("d2c_cyclecount", "rtl_cyclecount", "inventory"):
        identifier = f"metro_{report}_migrated"
        assert f"third_party_logistics_{identifier}" in jobs
        assert identifier in sensors
        assert f"{identifier}_additional_schedule" in schedules


def test_the_family_is_registered() -> None:
    """Tests the 3PL definitions merge Metro's."""
    assert definitions.defs in FAMILY_DEFINITIONS
