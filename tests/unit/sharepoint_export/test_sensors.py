"""Tests for SharePoint export sensors."""

from unittest import mock

import dagster
from sharkninja.sharepoint_export import sensors


def _build_snowflake_resource(row: tuple[int, int] | None) -> mock.Mock:
    snowflake = mock.MagicMock()
    connection = mock.MagicMock()
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = row
    connection.cursor.return_value = cursor
    snowflake.get_connection.return_value.__enter__.return_value = connection
    return snowflake


def test_sensor_skips_when_no_period_found() -> None:
    """Sensor returns no run requests when no period is returned."""
    sensor = sensors.build_consensus_snapshot_sensor(
        dagster.define_asset_job("sharepoint_export_consensus_snapshot")
    )
    context = dagster.build_sensor_context()
    result = sensor(context, snowflake=_build_snowflake_resource(None))
    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests == []


def test_sensor_skips_when_period_is_unchanged() -> None:
    """Sensor returns no run requests when period equals cursor."""
    sensor = sensors.build_consensus_snapshot_sensor(
        dagster.define_asset_job("sharepoint_export_consensus_snapshot")
    )
    context = dagster.build_sensor_context(cursor="2026-07")
    result = sensor(context, snowflake=_build_snowflake_resource((2026, 7)))
    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests == []


def test_sensor_emits_run_request_when_period_changes() -> None:
    """Sensor emits a run request when a new period is detected."""
    sensor = sensors.build_consensus_snapshot_sensor(
        dagster.define_asset_job("sharepoint_export_consensus_snapshot")
    )
    context = dagster.build_sensor_context(cursor="2026-07")
    result = sensor(context, snowflake=_build_snowflake_resource((2026, 8)))
    assert isinstance(result, dagster.SensorResult)
    assert result.cursor == "2026-08"
    assert result.run_requests is not None
    assert len(result.run_requests) == 1
    run_request = result.run_requests[0]
    assert run_request.run_key == "2026-08"
    assert run_request.run_config
    assert run_request.run_config["ops"]["consensus_snapshot_export"][
        "config"
    ] == {
        "consensus_year": 2026,
        "consensus_month": 8,
    }
