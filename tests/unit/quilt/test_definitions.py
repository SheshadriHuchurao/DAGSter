"""Tests for the Quilt.AI Dagster definitions."""

import dagster
from sharkninja import definitions as sharkninja_definitions
from sharkninja.common import constants, env_id
from sharkninja.quilt import definitions as quilt_definitions


def test_job_and_sensor_are_registered() -> None:
    """The merged definitions expose the Quilt job, sensor, and assets."""
    assert sharkninja_definitions.defs.get_job_def("quilt_ingest")
    sensor_names = {
        sensor.name for sensor in sharkninja_definitions.defs.sensors or []
    }
    assert "quilt_delivery_sensor" in sensor_names
    selection = quilt_definitions.quilt_ingest_job.selection
    assert selection.resolve(quilt_definitions.quilt_assets) == {
        dagster.AssetKey("quilt_runs"),
        dagster.AssetKey("quilt_answers"),
        dagster.AssetKey("quilt_components"),
        dagster.AssetKey("quilt_product_response_pools"),
    }


def test_sensor_is_environment_gated() -> None:
    """The sensor targets the job and uses the environment's default
    status."""
    sensor = quilt_definitions.quilt_delivery_sensor
    assert sensor.job_name == "quilt_ingest"
    assert sensor.default_status == env_id.default_sensor_status
    assert sensor.minimum_interval_seconds == constants.FIFTEEN_MINUTES
