# pylint: disable=duplicate-code
"""Unit tests for the Havas Spyne Shark definitions."""

import os
from typing import Any
from unittest.mock import patch

# Set dummy AWS environment variables to prevent live network calls during import
os.environ.setdefault("DAGSTER_AWS_ACCESS_KEY_ID", "mock_key")
os.environ.setdefault("DAGSTER_AWS_SECRET_ACCESS_KEY", "mock_secret")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


# Apply module-level patches at compilation time to intercept underlying
# Dagster and filesystem infrastructure initialization calls.
_s3_patcher = patch("dagster_aws.s3.sensor.get_objects", return_value=[])
_fs_patcher = patch("sharkninja.havas_edge.assets.main.filesystem")

_S3_PATCHER_STARTED = False
_FS_PATCHER_STARTED = False

try:
    _s3_patcher.start()
    _S3_PATCHER_STARTED = True

    _fs_patcher.start()
    _FS_PATCHER_STARTED = True
except (AttributeError, ModuleNotFoundError):
    pass


# pylint: disable=wrong-import-position
from sharkninja.havas_edge.definitions import defs, havas_edge_spyne_job

# pylint: enable=wrong-import-position


def teardown_module(_module: Any) -> None:
    """Clean up module-level patches safely after all tests conclude."""
    if _S3_PATCHER_STARTED:
        _s3_patcher.stop()
    if _FS_PATCHER_STARTED:
        _fs_patcher.stop()


# --- Tests ---


def test_definitions_exist() -> None:
    """Test that defs exists."""
    assert defs is not None


def test_job_exists() -> None:
    """Test that job is defined."""
    assert havas_edge_spyne_job is not None
    assert havas_edge_spyne_job.name == "havas_edge_spyne_job"


def test_defs_has_assets() -> None:
    """Test definitions has assets."""
    assert len(list(defs.resolve_asset_graph().assets_defs)) > 0


def test_defs_has_jobs() -> None:
    """Test definitions has jobs."""
    assert defs.get_job_def("havas_edge_spyne_job") is not None


def test_defs_resource_keys() -> None:
    """Test definitions has the required DLT resource keys."""
    assert defs.resources is not None
    # pylint: disable=unsupported-membership-test
    assert "havas_dlt_resource" in defs.resources
    # pylint: enable=unsupported-membership-test
