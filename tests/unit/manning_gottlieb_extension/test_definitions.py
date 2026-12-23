# pylint: disable=duplicate-code
"""Unit tests for the Manning Gottlieb extension definitions."""

import os
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch

# Set dummy env vars so boto3 doesn't complain about missing credentials
os.environ.setdefault("DAGSTER_AWS_ACCESS_KEY_ID", "mock_key")
os.environ.setdefault("DAGSTER_AWS_SECRET_ACCESS_KEY", "mock_secret")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def get_yesterday_str() -> str:
    """Return yesterday's date as YYYYMMDD, evaluated at call time.

    Mirrors the exact logic implemented in definitions.py to ensure test environment consistency.
    """
    return (datetime.now() - timedelta(days=1)).strftime("%Y%m%d")


yesterday_str = get_yesterday_str()

# Dynamic mock filename based on yesterday's date
MOCK_S3_KEY = (
    f"mguser/Data Share Extension MG x SN-*-20251001-{yesterday_str}.xlsx"
)

# Intercept calls globally targeting the original source modules
_s3_patcher = patch(
    "dagster_aws.s3.sensor.get_objects",
    return_value=[{"Key": MOCK_S3_KEY}],
)

# If assets file runs filesystem code on import, block it globally
_fs_patcher = patch(
    "sharkninja.manning_gottlieb_extension.assets.main.filesystem"
)

# Start patchers BEFORE importing local code
_s3_patcher.start()
try:
    _fs_patcher.start()
except (AttributeError, ModuleNotFoundError):
    pass

# Now safe to import everything else safely
# pylint: disable=wrong-import-position
from dagster import SensorResult, SkipReason, build_sensor_context
from sharkninja.manning_gottlieb_extension.definitions import (
    defs,
    manning_gottlieb_extension_job,
    manning_gottlieb_extension_sensor,
)

# pylint: enable=wrong-import-position


def teardown_module(_module: Any) -> None:
    """Stops the module-level patches cleanly when this file finishes."""
    _fs_patcher.stop()
    _s3_patcher.stop()


def test_definitions_exist() -> None:
    """Test that defs exists."""
    assert defs is not None


def test_job_exists() -> None:
    """Test that job is defined."""
    assert manning_gottlieb_extension_job is not None
    assert (
        manning_gottlieb_extension_job.name == "manning_gottlieb_extension_job"
    )


def test_sensor_exists() -> None:
    """Test that sensor is defined and callable."""
    assert manning_gottlieb_extension_sensor is not None
    assert callable(manning_gottlieb_extension_sensor)


def test_sensor_with_empty_s3_bucket() -> None:
    """Test sensor when absolutely no objects are found in S3 under the prefix."""
    mock_s3_resource = MagicMock()
    mock_s3_resource.get_client.return_value = MagicMock()

    context = build_sensor_context(cursor=None)

    with patch(
        "sharkninja.manning_gottlieb_extension.definitions.get_objects",
        return_value=[],
    ):
        result = manning_gottlieb_extension_sensor(
            context=context, new_s3_resource=mock_s3_resource
        )

        assert isinstance(result, SkipReason)
        assert result.skip_message is not None
        assert "No objects found under prefix" in result.skip_message


def test_sensor_with_no_matching_files() -> None:
    """Test sensor when objects exist in S3 but none match the configuration pattern."""
    mock_s3_resource = MagicMock()
    mock_s3_resource.get_client.return_value = MagicMock()

    context = build_sensor_context(cursor=None)

    unrelated_files = [{"Key": "mguser/unrelated_file_001.txt"}]

    with patch(
        "sharkninja.manning_gottlieb_extension.definitions.get_objects",
        return_value=unrelated_files,
    ):
        result = manning_gottlieb_extension_sensor(
            context=context, new_s3_resource=mock_s3_resource
        )

        assert isinstance(result, SkipReason)
        assert result.skip_message is not None
        assert "No files matching pattern" in result.skip_message


def test_sensor_with_matching_files() -> None:
    """Test sensor when matching files found returns SensorResult."""
    mock_s3_resource = MagicMock()
    mock_s3_resource.get_client.return_value = MagicMock()

    context = build_sensor_context(cursor=None)

    current_mock_key = f"mguser/Data Share Extension MG x SN-*-20251001-{get_yesterday_str()}.xlsx"
    matching_file = {"Key": current_mock_key}

    with patch(
        "sharkninja.manning_gottlieb_extension.definitions.get_objects",
        return_value=[matching_file],
    ):
        result = manning_gottlieb_extension_sensor(
            context=context, new_s3_resource=mock_s3_resource
        )

        assert isinstance(result, SensorResult)
        assert result.run_requests is not None
        assert (
            result.run_requests[0].run_key
            == f"mg_s3_event_{matching_file['Key']}"
        )


def test_defs_has_assets() -> None:
    """Test definitions has assets."""
    assets = list(defs.resolve_asset_graph().assets_defs)
    assert len(assets) > 0


def test_defs_has_jobs() -> None:
    """Test definitions has jobs."""
    job = defs.get_job_def("manning_gottlieb_extension_job")
    assert job is not None


def test_defs_has_sensors() -> None:
    """Test definitions has sensors."""
    sensor = defs.get_sensor_def("manning_gottlieb_extension_sensor")
    assert sensor is not None


def test_sensor_with_wrong_vendor_config() -> None:
    """Test sensor behavior when vendor config is missing."""
    mock_s3_resource = MagicMock()
    mock_s3_resource.get_client.return_value = MagicMock()

    context = build_sensor_context(cursor=None)

    with patch(
        "sharkninja.manning_gottlieb_extension.definitions._constants"
    ) as mock_constants:
        mock_constants.VENDOR_CONFIGS = []

        result = manning_gottlieb_extension_sensor(
            context=context, new_s3_resource=mock_s3_resource
        )

        assert isinstance(result, SkipReason)
        assert result.skip_message is not None
        assert (
            "Vendor config for manning_gottlieb not found"
            in result.skip_message
        )


def test_sensor_minimum_interval() -> None:
    """Test sensor has 4-hour interval set (14,400 seconds)."""
    sensor = defs.get_sensor_def("manning_gottlieb_extension_sensor")
    assert sensor.minimum_interval_seconds == 14400


def test_defs_resource_keys() -> None:
    """Test definitions has the required resource keys."""
    resource_keys = defs.get_repository_def().get_top_level_resources().keys()

    assert "sftp_2_dlt_resource" in resource_keys
    assert "dlt_resource_east_2" in resource_keys

    sensor_def = defs.get_sensor_def("manning_gottlieb_extension_sensor")
    assert "new_s3_resource" in sensor_def.required_resource_keys
