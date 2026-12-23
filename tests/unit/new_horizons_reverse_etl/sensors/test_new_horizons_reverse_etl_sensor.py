"""Unit tests for the new_horizons_reverse_etl sensor."""

# pylint: disable=redefined-outer-name
# pylint: disable=unused-argument
# isort: off

import json
from unittest.mock import MagicMock, patch

import pytest

from dagster import SensorEvaluationContext, SensorResult
from sharkninja.new_horizons_reverse_etl.sensors import (
    new_horizons_reverse_etl_sensor,
)

# isort: on


@pytest.fixture
def mock_env_vars(monkeypatch):
    """Fixture to mock environment variables."""
    monkeypatch.setenv("AWS_S3_BUCKET_NAME", "test-bucket")


@pytest.fixture
def mock_boto3():
    """Fixture to mock boto3 S3 resource and Bucket."""
    with patch(
        "sharkninja.new_horizons_reverse_etl.sensors.boto3.resource"
    ) as mock_boto3_resource:
        mock_s3_resource = MagicMock()
        mock_bucket = MagicMock()
        mock_boto3_resource.return_value = mock_s3_resource
        mock_s3_resource.Bucket.return_value = mock_bucket
        yield mock_bucket


@pytest.fixture
def mock_constants():
    """Fixture to mock constants."""
    with patch(
        "sharkninja.new_horizons_reverse_etl.sensors.BASE_PATH", "base/path"
    ):
        with patch(
            "sharkninja.new_horizons_reverse_etl.sensors.NEW_HORIZONS_PREFIX_MAP",
            {"source_prefix": "destination_path"},
        ):
            yield


def test_new_horizons_reverse_etl_sensor(
    mock_env_vars, mock_boto3, mock_constants
):
    """Test the new_horizons_reverse_etl_sensor function."""
    mock_bucket = mock_boto3

    mock_s3_object_1 = MagicMock()
    mock_s3_object_1.key = "base/path/source_prefix/file1.txt"
    mock_s3_object_1.last_modified.timestamp.return_value = 1234567890

    mock_s3_object_2 = MagicMock()
    mock_s3_object_2.key = "base/path/source_prefix/file2.txt"
    mock_s3_object_2.last_modified.timestamp.return_value = 1234567891

    mock_bucket.objects.filter.return_value = [
        mock_s3_object_1,
        mock_s3_object_2,
    ]

    context = MagicMock(spec=SensorEvaluationContext)
    context.cursor = None

    sensor_result = new_horizons_reverse_etl_sensor(context)

    assert isinstance(sensor_result, SensorResult)
    assert len(sensor_result.run_requests) == 2

    expected_run_keys = {
        f"new_horizons_reverse_etl_{mock_s3_object_1.key}_{1234567890}",
        f"new_horizons_reverse_etl_{mock_s3_object_2.key}_{1234567891}",
    }
    run_request_keys = {rr.run_key for rr in sensor_result.run_requests}
    assert run_request_keys == expected_run_keys

    expected_cursor = json.dumps(
        {
            mock_s3_object_1.key: 1234567890,
            mock_s3_object_2.key: 1234567891,
        }
    )
    assert sensor_result.cursor == expected_cursor

    for run_request in sensor_result.run_requests:
        run_config = run_request.run_config
        assert "ops" in run_config
        assert "new_horizons_reverse_etl" in run_config["ops"]
        config = run_config["ops"]["new_horizons_reverse_etl"]["config"]
        assert config["bucket"] == "test-bucket"
        assert config["sftp_destination"] == "destination_path"
        assert config["key"] in {mock_s3_object_1.key, mock_s3_object_2.key}
        assert config["filename"] == config["key"].split("/")[-1]
