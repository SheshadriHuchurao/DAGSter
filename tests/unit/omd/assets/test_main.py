"""Unit tests for the OMD asset components and orchestration layers."""

import io
import os
import pathlib
import sys
from typing import Any, Iterable, Iterator, cast
from unittest.mock import MagicMock, PropertyMock, patch

import dlt
import pytest
from dlt.extract.exceptions import ResourceExtractionError
from dlt.pipeline.exceptions import PipelineStepFailed

from dagster import build_asset_context
from dagster._core.execution.context.asset_execution_context import (
    AssetExecutionContext,
)
from sharkninja.omd.assets.main import (
    _get_latest_s3_file_glob,
    create_load_data_resource,
    omd_assets,
    omd_source,
)

# Ensure project root is visible before fetching local modules
_CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.abspath(
    os.path.join(_CURRENT_DIR, "..", "..", "..", "..")
)
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

PATCH_TARGET_MODULE = "sharkninja.omd.assets.main"

# ==========================================
# HELPERS
# ==========================================


def create_mock_file_item(file_path: str, csv_content: str) -> MagicMock:
    """Helper utility to construct a mocked file item with custom S3 path and CSV content."""
    mock_file_item = MagicMock()
    mock_file_item.get.return_value = file_path
    mock_file_item.open.return_value.__enter__.return_value = io.StringIO(
        csv_content
    )
    return mock_file_item


# ==========================================
# FIXTURES
# ==========================================


@pytest.fixture
def mock_vendor_configs():
    """Provides isolated configurations mimicking _constants.py."""
    return [
        {
            "vendor": "omd",
            "prefix": "omd/To_SharkNinja",
            "file_glob": "*.csv",
            "header": 0,
        }
    ]


@pytest.fixture
def mock_dagster_context():
    """Provides a mocked Dagster AssetExecutionContext with empty tags."""
    context = build_asset_context()
    mock_run = MagicMock()
    mock_run.tags = {}

    with patch.object(
        AssetExecutionContext,
        "run",
        new_callable=PropertyMock,
        return_value=mock_run,
    ):
        yield context


# ==========================================
# TESTS FOR: create_load_data_resource
# ==========================================


def test_create_load_data_resource_success():
    """Test data resource successfully yields flattened dictionary records from CSV."""
    config = {"header": 0}
    mock_file = create_mock_file_item(
        file_path="s3://bucket/omd/To_SharkNinja/data.csv",
        csv_content="col1,col2,Unnamed: 2\nval1,val2,\n",
    )

    dlt_resource = create_load_data_resource([mock_file], config)
    records = list(dlt_resource)

    assert len(records) == 1
    assert records[0]["col1"] == "val1"
    assert records[0]["col2"] == "val2"
    assert "_raw_filename" in records[0]
    assert "Unnamed: 2" not in records[0]


def test_create_load_data_resource_picks_up_new_csv_column() -> None:
    """A column added to the CSV that isn't in the old table shows up in the output records."""
    old_table_columns = ["col1", "col2"]
    config = {"header": 0}
    # trailing comma in the header row leaves the 4th column with no name
    mock_file = create_mock_file_item(
        file_path="s3://bucket/omd/To_SharkNinja/data.csv",
        csv_content="col1,col2,new_col,\nval1,val2,val3,val4\n",
    )

    dlt_resource = create_load_data_resource([mock_file], config)
    records = list(dlt_resource)

    final_table_columns = set(records[0].keys())
    # "_raw_filename" is added by the pipeline itself (source file path), not the CSV
    assert final_table_columns == set(old_table_columns) | {
        "new_col",
        "_raw_filename",
    }
    assert records[0]["new_col"] == "val3"


def test_create_load_data_resource_all_empty_column_still_lands_in_schema(
    tmp_path: pathlib.Path,
) -> None:
    """A column that is empty in every row still ends up in the destination schema.

    dlt can only infer a column's type from a non-null value, so without an
    explicit hint an all-null column is silently dropped instead of added.
    """
    config = {"header": 0}
    mock_file = create_mock_file_item(
        file_path="s3://bucket/omd/To_SharkNinja/data.csv",
        csv_content="col1,col2,new_empty_col\nval1,val2,\nval3,val4,\n",
    )
    dlt_resource = create_load_data_resource([mock_file], config)

    @dlt.source
    def mock_source() -> Iterator[Any]:
        yield dlt_resource

    pipeline = dlt.pipeline(
        pipeline_name=f"test_omd_pipeline_{tmp_path.name}",
        pipelines_dir=str(tmp_path / "pipelines"),
        destination=dlt.destinations.filesystem(
            bucket_url=f"file://{tmp_path}"
        ),
        dataset_name="test_dataset",
    )
    pipeline.run(mock_source())

    schema_columns = pipeline.default_schema.get_table("omd_export")["columns"]
    assert "new_empty_col" in schema_columns


def test_create_load_data_resource_preserves_type_of_temporarily_empty_column(
    tmp_path: pathlib.Path,
) -> None:
    """A column that was already typed from real data keeps that type when a
    later file happens to have it all-empty (the text hint must not overwrite it).
    """

    def run_load(csv_content: str) -> Any:
        mock_file = create_mock_file_item(
            file_path="s3://bucket/omd/To_SharkNinja/data.csv",
            csv_content=csv_content,
        )
        dlt_resource = create_load_data_resource([mock_file], {"header": 0})

        @dlt.source
        def mock_source() -> Iterator[Any]:
            yield dlt_resource

        pipeline = dlt.pipeline(
            pipeline_name=f"test_omd_pipeline_{tmp_path.name}",
            pipelines_dir=str(tmp_path / "pipelines"),
            destination=dlt.destinations.filesystem(
                bucket_url=f"file://{tmp_path}"
            ),
            dataset_name="test_dataset",
        )
        pipeline.run(mock_source())
        return pipeline.default_schema.get_table("omd_export")["columns"]

    run_load("col1,col2,num_col\nval1,val2,5\nval3,val4,7\n")
    columns_after_empty_run = run_load(
        "col1,col2,num_col\nval1,val2,\nval3,val4,\n"
    )

    assert columns_after_empty_run["num_col"]["data_type"] == "bigint"


def test_create_load_data_resource_empty_file_throws_runtime_error():
    """Test that a data file processed with 0 valid rows raises a error wrapper."""
    config = {"header": 0}
    mock_file = create_mock_file_item(
        file_path="s3://bucket/omd/To_SharkNinja/empty.csv",
        csv_content="col1,col2\n,\n",
    )

    dlt_resource = create_load_data_resource([mock_file], config)

    with pytest.raises(
        ResourceExtractionError, match="ABORTING RUN: Target file was opened"
    ):
        list(dlt_resource)


# ==========================================
# TESTS FOR: _get_latest_s3_file_glob
# ==========================================


@patch(f"{PATCH_TARGET_MODULE}.get_objects")
@patch("boto3.client")
def test_get_latest_s3_file_glob_returns_latest_key(
    _mock_boto_client, mock_get_objects
):
    """Test that the helper identifies and strips the latest key string match correctly."""
    mock_get_objects.return_value = [
        {"Key": "omd/To_SharkNinja/2026-01-01_spend.csv"},
        {"Key": "omd/To_SharkNinja/2026-06-25_spend.csv"},
        {"Key": "omd/To_SharkNinja/unrelated_file.txt"},
    ]

    glob_pattern = _get_latest_s3_file_glob(
        prefix="omd/To_SharkNinja",
        file_glob_default="*_spend.csv",
        aws_access_key="fake_key",
        aws_secret_key="fake_secret",
    )

    assert glob_pattern == "2026-06-25_spend.csv"


@patch(f"{PATCH_TARGET_MODULE}.get_objects")
@patch("boto3.client")
def test_get_latest_s3_file_glob_no_match_fallback(
    _mock_boto_client, mock_get_objects
):
    """Test that a secure, non-existent glob structure is returned if no files match."""
    mock_get_objects.return_value = [{"Key": "omd/To_SharkNinja/image.png"}]

    glob_pattern = _get_latest_s3_file_glob(
        prefix="omd/To_SharkNinja",
        file_glob_default="*.csv",
        aws_access_key="fake_key",
        aws_secret_key="fake_secret",
    )

    assert glob_pattern == "NON_EXISTENT_FALLBACK_PATTERN_SAFE_STOP"


# ==========================================
# TESTS FOR: omd_source
# ==========================================


@patch(f"{PATCH_TARGET_MODULE}.VENDOR_CONFIGS")
@patch(f"{PATCH_TARGET_MODULE}.filesystem")
@patch(f"{PATCH_TARGET_MODULE}.EnvVar")
def test_omd_source_with_target_file_key(
    mock_env_var, mock_filesystem, mock_configs
):
    """Test source building passes explicit run keys down to filesystem initialization."""
    mock_configs.__iter__.return_value = [
        {
            "vendor": "omd",
            "prefix": "omd/To_SharkNinja",
            "file_glob": "*.csv",
        }
    ]
    mock_env_var.return_value.get_value.return_value = "valid_cred_string"

    source_gen = omd_source(
        target_file_key="omd/To_SharkNinja/forced_target.csv"
    )

    try:
        _resources = list(source_gen)
    except RuntimeError:
        _resources = []

    mock_filesystem.assert_called_once()


# ==========================================
# TESTS FOR: omd_assets
# ==========================================


@patch(f"{PATCH_TARGET_MODULE}._get_latest_s3_file_glob")
def test_omd_assets_execution_flow(
    mock_get_glob, mock_dagster_context
):  # pylint: disable=redefined-outer-name
    """Test the end-to-end orchestration step for Asset generation via Dagster integration."""
    # Prevent the asset from executing a live S3 lookup
    mock_get_glob.return_value = "mocked_latest_file.csv"
    mock_dlt_resource = MagicMock()
    mock_dlt_resource.run.return_value = iter([])

    target_module = sys.modules[PATCH_TARGET_MODULE]

    with patch.object(target_module, "rename_env_vars"):
        raw = omd_assets(
            context=mock_dagster_context, omd_dlt_resource=mock_dlt_resource
        )
        results = list(cast(Iterable[Any], raw))

        assert os.environ["DLT_NORMALIZE__PARALLELISM"] == "4"
        assert (
            os.environ["DESTINATION__SNOWFLAKE__CREDENTIALS__CONNECT_TIMEOUT"]
            == "120"
        )

        assert isinstance(results, list)
        mock_dlt_resource.run.assert_called_once()


@patch(f"{PATCH_TARGET_MODULE}._get_latest_s3_file_glob")
def test_omd_assets_bubbles_pipeline_failure(
    mock_get_glob, mock_dagster_context
):  # pylint: disable=redefined-outer-name
    """Test that pipeline errors safely bubble up through asset execution logs."""
    # Prevent the asset from executing a live S3 lookup
    mock_get_glob.return_value = "mocked_latest_file.csv"
    mock_dlt_resource = MagicMock()

    mock_pipeline = MagicMock()
    mock_pipeline.pipeline_name = "omd_pipeline"

    mock_dlt_resource.run.side_effect = PipelineStepFailed(
        mock_pipeline,
        "extract",
        "dummy_load_id_12345",
        Exception("Database Timeout"),
    )

    target_module = sys.modules[PATCH_TARGET_MODULE]

    with patch.object(target_module, "rename_env_vars"):
        with pytest.raises(PipelineStepFailed):
            raw = omd_assets(
                context=mock_dagster_context,
                omd_dlt_resource=mock_dlt_resource,
            )
            list(cast(Iterable[Any], raw))

        mock_dlt_resource.run.assert_called_once()
