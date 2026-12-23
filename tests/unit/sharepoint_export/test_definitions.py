"""Tests for `sharepoint_export.definitions`."""

from sharkninja.sharepoint_export import _constants, definitions

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_definitions_register_assets_jobs_sensor_schedule_and_resource() -> (
    None
):
    """Definitions expose the expected Dagster objects."""
    assert definitions._consensus_snapshot_assets
    assert definitions._live_assets
    assert definitions._consensus_snapshot_job.name == (
        f"{_constants.DOMAIN}_consensus_snapshot"
    )
    assert definitions._live_job.name == f"{_constants.DOMAIN}_live"
    assert definitions._live_schedule.name == f"{_constants.DOMAIN}_live"
    assert definitions._live_schedule.job_name == definitions._live_job.name
    assert (
        definitions._consensus_snapshot_sensor.name
        == f"{_constants.DOMAIN}_consensus_snapshot_sensor"
    )
    assert definitions.defs.resources is not None
    assert (
        definitions.defs.resources.get("sharepoint_export_resource")
        is not None
    )
