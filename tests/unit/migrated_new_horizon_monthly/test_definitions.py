"""Unit tests for the module `definitions`."""

from sharkninja.migrated_new_horizon_monthly import definitions


def test_defs_has_assets() -> None:
    """The Dagster Definitions object contains at least one asset."""
    assert definitions.defs.assets
    assert len(list(definitions.defs.assets)) > 0


def test_defs_has_schedule() -> None:
    """The Dagster Definitions object includes the monthly refresh schedule."""
    assert definitions.defs.schedules
    assert len(list(definitions.defs.schedules)) == 1


def test_new_horizon_monthly_refresh_schedule_cron() -> None:
    """The monthly schedule uses the CRON_SCHEDULE constant."""
    assert (
        definitions.new_horizon_monthly_refresh_schedule.cron_schedule
        == definitions.CRON_SCHEDULE
    )


def test_new_horizon_monthly_refresh_schedule_job_name() -> None:
    """The schedule drives a job named new_horizon_monthly_refresh."""
    assert (
        definitions.new_horizon_monthly_refresh_schedule.job_name
        == "new_horizon_monthly"
    )
