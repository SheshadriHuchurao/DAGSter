"""Unit tests for omd Dagster definitions."""

import os
import sys
from typing import Any
from unittest.mock import patch

from dagster import JobDefinition
from sharkninja.omd.definitions import defs

# Set dummy AWS environment variables to prevent live network calls during import
os.environ.setdefault("DAGSTER_AWS_ACCESS_KEY_ID", "mock_key")
os.environ.setdefault("DAGSTER_AWS_SECRET_ACCESS_KEY", "mock_secret")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("SNOWFLAKE_DATABASE", "MOCK_DB")


# Apply module-level patches at compilation time to intercept underlying
# Dagster and filesystem infrastructure initialization calls.
_s3_patcher = patch("dagster_aws.s3.sensor.get_objects", return_value=[])
_fs_patcher = patch("sharkninja.omd.assets.main.filesystem")

_S3_PATCHER_STARTED = False
_FS_PATCHER_STARTED = False

try:
    _s3_patcher.start()
    _S3_PATCHER_STARTED = True

    _fs_patcher.start()
    _FS_PATCHER_STARTED = True
except (AttributeError, ModuleNotFoundError):
    pass


# Ensure project root is visible to prevent Pylint import errors
_CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.abspath(os.path.join(_CURRENT_DIR, "..", "..", ".."))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)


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
    """Test that job is defined and resolves properly to a JobDefinition."""
    omd_job: JobDefinition = defs.get_job_def("omd_job")

    assert omd_job is not None
    assert omd_job.name == "omd_job"


def test_defs_has_assets() -> None:
    """Test definitions has assets."""
    assert len(list(defs.resolve_asset_graph().assets_defs)) > 0


def test_defs_has_jobs() -> None:
    """Test definitions has jobs."""
    assert defs.resolve_job_def("omd_job") is not None


def test_defs_resource_keys() -> None:
    """Test definitions has the required DLT resource keys."""
    assert defs.resources is not None
    assert defs.resources.get("omd_dlt_resource") is not None
