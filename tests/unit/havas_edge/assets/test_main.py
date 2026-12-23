"""Unit tests for the Havas Spyne Shark assets."""

import io
import os
import sys
from datetime import datetime
from typing import Any, Iterable, cast
from unittest.mock import MagicMock, patch

import dagster_aws.s3.sensor
import pytest
from dlt.extract.exceptions import ResourceExtractionError

from dagster import build_asset_context

# Initialize safe environmental fallbacks prior to target module evaluation
os.environ.setdefault("DAGSTER_AWS_ACCESS_KEY_ID", "mock_key")
os.environ.setdefault("DAGSTER_AWS_SECRET_ACCESS_KEY", "mock_secret")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def get_today_str() -> str:
    """Return today's date as YYYYMMDD, evaluated at call time.

    Mirrors the dynamic date partitioning implemented in definitions.py.
    """
    return datetime.now().strftime("%Y%m%d")


MOCK_FILE_KEY = f"spyne_shark_ninja_export_{get_today_str()}.csv"

# Patch the underlying S3 sensor footprint directly before importing assets
s3_mock = patch.object(
    dagster_aws.s3.sensor,
    "get_objects",
    return_value=[{"Key": MOCK_FILE_KEY}],
)
s3_mock.start()

# pylint: disable=wrong-import-position
from sharkninja.havas_edge.assets.main import (
    create_load_data_resource,
    havas_edge_spyne_assets,
    havas_edge_spyne_pipeline,
    havas_edge_spyne_source,
)

# pylint: enable=wrong-import-position


def teardown_module(_module: Any) -> None:
    """Stop module-level patches after tests conclude."""
    s3_mock.stop()


def test_havas_edge_spyne_source_exists() -> None:
    """Test that havas_edge_spyne_source function exists and returns a source."""
    source = havas_edge_spyne_source()
    assert source is not None

    resources = list(getattr(source, "resources", {}).keys())
    assert len(resources) > 0


def test_havas_edge_spyne_pipeline_exists() -> None:
    """Test that pipeline is created with correct metadata."""
    assert havas_edge_spyne_pipeline is not None
    assert (
        havas_edge_spyne_pipeline.pipeline_name == "havas_edge_spyne_pipeline"
    )
    assert havas_edge_spyne_pipeline.dataset_name == "SFTP_US_EAST_1"


def test_havas_edge_spyne_assets_exists() -> None:
    """Test that asset function exists."""
    assert havas_edge_spyne_assets is not None


def test_havas_edge_spyne_assets_has_correct_group() -> None:
    """Test asset has correct group name."""
    specs = list(havas_edge_spyne_assets.specs)
    assert len(specs) > 0
    assert specs[0].group_name == "Havas_edge_spyne"


def test_havas_edge_spyne_assets_execution() -> None:
    """Test asset execution with mocked dlt resource."""
    mock_dlt_resource = MagicMock()
    mock_dlt_resource.run.return_value = iter([])

    context = build_asset_context()
    target_module = sys.modules["sharkninja.havas_edge.assets.main"]

    with patch.object(target_module, "rename_env_vars"):
        raw = havas_edge_spyne_assets(
            context=context, havas_dlt_resource=mock_dlt_resource
        )
        results = list(cast(Iterable[Any], raw))

        assert isinstance(results, list)
        mock_dlt_resource.run.assert_called_once()


def test_load_data_resource_logic() -> None:
    """Test that the source can be instantiated and applies table hints."""
    source = havas_edge_spyne_source()
    selected_resources = getattr(source, "selected_resources", {})
    resources = list(selected_resources.values())

    assert len(resources) > 0
    assert resources[0].name in ["havas_edge_source", "Havas_edge_spyne"]
    assert resources[0].table_name == "Havas_edge_spyne"


def test_asset_callable() -> None:
    """Test that asset is callable."""
    assert callable(havas_edge_spyne_assets)


def test_pipeline_destination() -> None:
    """Test pipeline destination is set to snowflake."""
    assert "snowflake" in str(havas_edge_spyne_pipeline.destination).lower()


def test_mocked_asset_with_multiple_calls() -> None:
    """Test asset can be called multiple times without state issues."""
    mock_dlt_resource = MagicMock()
    mock_dlt_resource.run.return_value = iter([])

    context = build_asset_context()
    target_module = sys.modules["sharkninja.havas_edge.assets.main"]

    with patch.object(target_module, "rename_env_vars"):
        call_1 = havas_edge_spyne_assets(
            context=context, havas_dlt_resource=mock_dlt_resource
        )
        results1 = list(cast(Iterable[Any], call_1))

        mock_dlt_resource.run.reset_mock()

        call_2 = havas_edge_spyne_assets(
            context=context, havas_dlt_resource=mock_dlt_resource
        )
        results2 = list(cast(Iterable[Any], call_2))

        assert isinstance(results1, list)
        assert isinstance(results2, list)


def _create_mock_file_item(
    csv_content: str, url: str = "s3://mock-bucket/file.csv"
) -> MagicMock:
    """Helper to mock a FileItemDict object yielded by dlt filesystem."""
    mock_item = MagicMock()
    mock_item.get.return_value = url
    mock_item.open.return_value.__enter__.return_value = io.StringIO(
        csv_content
    )
    return mock_item


def test_create_load_data_resource_success() -> None:
    """Test that data is correctly parsed, cleaned, and yielded from the resource."""
    csv_data = """   id   ,   name   ,Unnamed: 3
1,Shark,
2,Ninja,
"""
    mock_file = _create_mock_file_item(csv_data)
    config = {"header": 0}

    dlt_resource = create_load_data_resource(
        files_resource=[mock_file], config=config
    )
    records = list(dlt_resource)

    assert len(records) == 2
    assert "id" in records[0]
    assert "name" in records[0]
    assert "_raw_filename" in records[0]
    assert "Unnamed: 3" not in records[0]
    assert records[0]["id"] == 1
    assert records[0]["name"] == "Shark"


def test_create_load_data_resource_aborts_on_empty_rows() -> None:
    """Test that processing aborts under RuntimeError on row empty drops."""
    csv_data = "id,name,Unnamed: 2\n,,\n,,\n"
    mock_file = _create_mock_file_item(csv_data)
    config = {"header": 0}

    dlt_resource = create_load_data_resource(
        files_resource=[mock_file], config=config
    )

    with pytest.raises(ResourceExtractionError) as exc_info:
        list(dlt_resource)

    assert "ABORTING RUN" in str(exc_info.value)


def test_create_load_data_resource_skips_empty_files_but_passes_if_one_has_data() -> (
    None
):
    """Test parsing transitions over invalid structures gracefully when fallback options remain."""
    empty_csv = "id,name\n,,\n"
    valid_csv = "id,name\n3,Vacuum\n"

    mock_file_empty = _create_mock_file_item(
        empty_csv, url="s3://bucket/empty.csv"
    )
    mock_file_valid = _create_mock_file_item(
        valid_csv, url="s3://bucket/valid.csv"
    )

    config = {"header": 0}
    dlt_resource = create_load_data_resource(
        files_resource=[mock_file_empty, mock_file_valid], config=config
    )

    records = list(dlt_resource)
    assert len(records) == 1
    assert records[0]["name"] == "Vacuum"
    assert records[0]["_raw_filename"] == "s3://bucket/valid.csv"
