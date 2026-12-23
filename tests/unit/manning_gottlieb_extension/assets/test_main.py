# pylint: disable=duplicate-code
"""Unit tests for the Manning Gottlieb extension assets."""

import os
from datetime import datetime, timedelta
from typing import Any, Iterable, cast
from unittest.mock import MagicMock, patch

# Set env vars so EnvVar("DAGSTER_AWS_*").get_value() returns strings when
# the module under test is imported below.
os.environ.setdefault("DAGSTER_AWS_ACCESS_KEY_ID", "mock_key")
os.environ.setdefault("DAGSTER_AWS_SECRET_ACCESS_KEY", "mock_secret")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def get_yesterday_str() -> str:
    """Return yesterday's date as YYYYMMDD, evaluated at call time.

    Mirrors the exact dynamic behavior implemented in definitions.py.
    """
    return (datetime.now() - timedelta(days=1)).strftime("%Y%m%d")


yesterday_str = get_yesterday_str()
MOCK_FILE_KEY = (
    f"mguser/Data Share Extension MG x SN-*-20251001-{yesterday_str}.xlsx"
)

# CRITICAL MODULE PATCHING AT IMPORT TIME
# We must intercept BOTH 'get_objects' and 'filesystem' before importing 'main.py'
# because `@dlt_assets` fires the source definition instantly.
_s3_patcher = patch(
    "dagster_aws.s3.sensor.get_objects",
    return_value=[{"Key": MOCK_FILE_KEY}],
)
_fs_patcher = patch(
    "sharkninja.manning_gottlieb_extension.assets.main.filesystem"
)

_s3_patcher.start()
_fs_patcher.start()

# pylint: disable=wrong-import-position
from dagster import build_asset_context
from sharkninja.manning_gottlieb_extension.assets.main import (
    manning_gottlieb_extension_assets,
    manning_gottlieb_extension_pipeline,
    manning_gottlieb_extension_source,
)

# pylint: enable=wrong-import-position


def teardown_module(_module: Any) -> None:
    """Stops the module-level patches cleanly when this file finishes."""
    _fs_patcher.stop()
    _s3_patcher.stop()


def test_manning_gottlieb_extension_source_exists() -> None:
    """Test that manning_gottlieb_extension_source function exists and returns a source."""
    source = manning_gottlieb_extension_source()
    assert source is not None
    # pylint: disable=no-member
    resources = list(source.resources.keys())
    assert len(resources) > 0


def test_manning_gottlieb_extension_pipeline_exists() -> None:
    """Test that pipeline is created with correct metadata."""
    assert manning_gottlieb_extension_pipeline is not None
    assert (
        manning_gottlieb_extension_pipeline.pipeline_name
        == "manning_gottlieb_extension_pipeline"
    )
    assert manning_gottlieb_extension_pipeline.dataset_name == "SFTP_US_EAST_1"


def test_manning_gottlieb_extension_assets_exists() -> None:
    """Test that asset function exists."""
    assert manning_gottlieb_extension_assets is not None


def test_manning_gottlieb_extension_assets_has_correct_group() -> None:
    """Test asset has correct group name."""
    specs = list(manning_gottlieb_extension_assets.specs)
    assert len(specs) > 0
    assert specs[0].group_name == "manning_gottlieb_extension"


def test_manning_gottlieb_extension_assets_execution() -> None:
    """Test asset execution with mocked dlt resource."""
    mock_dlt_resource = MagicMock()
    mock_dlt_resource.run.return_value = iter([])

    context = build_asset_context()

    with patch(
        "sharkninja.manning_gottlieb_extension.assets.main.rename_env_vars"
    ):
        raw = manning_gottlieb_extension_assets(
            context=context, sftp_2_dlt_resource=mock_dlt_resource
        )
        results = list(cast(Iterable[Any], raw))

        assert isinstance(results, list)
        mock_dlt_resource.run.assert_called_once()


def test_load_data_resource_logic() -> None:
    """Test that the source can be instantiated."""
    source = manning_gottlieb_extension_source()
    # pylint: disable=no-member
    resources = list(source.selected_resources.values())
    assert len(resources) > 0
    assert resources[0].name == "manning_gottlieb_resource"


def test_asset_callable() -> None:
    """Test that asset is callable."""
    assert callable(manning_gottlieb_extension_assets)


def test_pipeline_destination() -> None:
    """Test pipeline destination is set to snowflake."""
    assert (
        "snowflake"
        in str(manning_gottlieb_extension_pipeline.destination).lower()
    )


def test_mocked_asset_with_multiple_calls() -> None:
    """Test asset can be called multiple times without state issues."""
    mock_dlt_resource = MagicMock()
    mock_dlt_resource.run.return_value = iter([])

    context = build_asset_context()

    with patch(
        "sharkninja.manning_gottlieb_extension.assets.main.rename_env_vars"
    ):
        call_1 = manning_gottlieb_extension_assets(
            context=context, sftp_2_dlt_resource=mock_dlt_resource
        )
        results1 = list(cast(Iterable[Any], call_1))

        mock_dlt_resource.run.reset_mock()

        call_2 = manning_gottlieb_extension_assets(
            context=context, sftp_2_dlt_resource=mock_dlt_resource
        )
        results2 = list(cast(Iterable[Any], call_2))

        assert isinstance(results1, list)
        assert isinstance(results2, list)
