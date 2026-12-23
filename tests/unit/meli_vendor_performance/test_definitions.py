"""In this module are tests for the module `definitions`."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import dagster
from sharkninja.meli_vendor_performance import _constants, definitions


def test_job_and_schedule_names() -> None:
    """Tests the names and the tag which the common helper sets."""
    job = definitions._weekly_job
    assert job.name == "meli_vendor_performance_weekly"
    assert job.tags is not None
    assert job.tags["domain"] == "meli_vendor_performance"
    assert definitions._weekly_schedule.name == job.name


def test_schedule_runs_on_tuesday_morning_in_mexico() -> None:
    """Tests the cron expression and the time zone of the schedule."""
    # The repo adds the real resources when it merges the modules. This test
    # needs placeholder resources to build the schedule.
    placeholder = dagster.ResourceDefinition.hardcoded_resource(object())
    defs = dagster.Definitions(
        assets=definitions._assets,
        jobs=definitions.defs.jobs,
        schedules=definitions.defs.schedules,
        resources={"new_s3_resource": placeholder, "snowflake": placeholder},
    )
    schedule = defs.get_schedule_def(definitions._weekly_schedule.name)
    assert schedule.cron_schedule == (
        f"{_constants.SCHEDULE_MINUTE} {_constants.SCHEDULE_HOUR} * * "
        f"{_constants.SCHEDULE_DAY_OF_WEEK}"
    )
    assert schedule.execution_timezone == _constants.TIMEZONE


def test_definitions_hold_four_assets() -> None:
    """Tests that the fetch asset and the three table assets are loaded."""
    asset_keys = {
        key.to_user_string()
        for asset in definitions._assets
        for key in asset.keys
    }
    assert asset_keys == {
        "meli_vendor_performance_s3",
        "meli_periods_table",
        "meli_summary_metrics_table",
        "meli_products_table",
    }
