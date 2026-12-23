"""Tests for the Cosmos material-cost assets."""

import io
import unittest.mock
from typing import Any

import pandas as pd
import pytest

import dagster
from sharkninja.apac_supply_chain import constants
from sharkninja.apac_supply_chain.assets import cosmos_material_data


def _compute_asset(asset_definition: object) -> Any:
    """Returns the decorated compute function from an asset definition."""
    return asset_definition.op.compute_fn.decorated_fn  # type: ignore[attr-defined]


def test_sharepoint_asset_uploads_cleaned_csv(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The asset parses and cleans the matching workbook, then sends it to S3."""
    context = dagster.build_asset_context()
    source_file = unittest.mock.MagicMock(
        name=constants.COSMOS_MATERIAL_FILE_NAME
    )
    source_file.name = constants.COSMOS_MATERIAL_FILE_NAME
    dataframe = pd.DataFrame({"Material": ["ABC"]})
    mock_get_resource = unittest.mock.MagicMock()
    mock_get_site = unittest.mock.MagicMock()
    mock_get_files = unittest.mock.MagicMock(return_value=[source_file])
    mock_download = unittest.mock.MagicMock(
        return_value=io.BytesIO(b"workbook")
    )
    mock_parse = unittest.mock.MagicMock(return_value=dataframe)
    mock_clean = unittest.mock.MagicMock(return_value=dataframe)
    mock_upload = unittest.mock.MagicMock()
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "get_sharepoint_resource",
        mock_get_resource,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "get_sharepoint_site",
        mock_get_site,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "get_sharepoint_files",
        mock_get_files,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "download_sharepoint_file",
        mock_download,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "parse_bytes_to_dataframe",
        mock_parse,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "clean_dataframe",
        mock_clean,
    )
    monkeypatch.setattr(
        cosmos_material_data.common_utils,
        "upload_to_s3",
        mock_upload,
    )

    site = unittest.mock.MagicMock()
    mock_get_site.return_value = site
    folder_query = site.lists[
        constants.COSMOS_MATERIAL_SHAREPOINT_LIBRARY_NAME
    ].drive.root.get_by_path.return_value.get.return_value.execute_query
    folder = folder_query.return_value

    result = _compute_asset(
        cosmos_material_data.cosmos_material_sharepoint_to_s3
    )(context, unittest.mock.MagicMock())

    mock_get_resource.assert_called_once_with(context)
    mock_get_files.assert_called_once_with(folder)
    mock_download.assert_called_once_with(source_file)
    mock_parse.assert_called_once_with(b"workbook", source_file.name, context)
    mock_clean.assert_called_once_with(dataframe, source_file.name)
    mock_upload.assert_called_once()
    assert result.metadata["source_file"] == source_file.name
    assert result.metadata["row_count"] == 1


def test_sharepoint_asset_fails_when_source_file_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing configured workbook fails instead of materializing empty data."""
    context = dagster.build_asset_context()
    site = unittest.mock.MagicMock()
    mock_get_resource = unittest.mock.MagicMock()
    mock_get_site = unittest.mock.MagicMock(return_value=site)
    mock_get_files = unittest.mock.MagicMock(return_value=[])
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "get_sharepoint_resource",
        mock_get_resource,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "get_sharepoint_site",
        mock_get_site,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "get_sharepoint_files",
        mock_get_files,
    )

    with pytest.raises(FileNotFoundError, match="SharePoint source file"):
        _compute_asset(cosmos_material_data.cosmos_material_sharepoint_to_s3)(
            context, unittest.mock.MagicMock()
        )

    mock_get_resource.assert_called_once_with(context)


def test_snowflake_asset_loads_from_s3(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The Snowflake asset creates its stage and loads the dated S3 folder."""
    context = dagster.build_asset_context()
    snowflake = unittest.mock.MagicMock()
    connection = snowflake.get_connection.return_value.__enter__.return_value
    monkeypatch.setattr(
        cosmos_material_data.constants,
        "APAC_SNOWFLAKE_DATABASE",
        "test_database",
    )
    monkeypatch.setattr(
        cosmos_material_data.constants,
        "APAC_SNOWFLAKE_SCHEMA",
        "test_schema",
    )
    mock_get_logger = unittest.mock.MagicMock()
    mock_set_database = unittest.mock.MagicMock()
    mock_log_db = unittest.mock.MagicMock()
    mock_create_stage = unittest.mock.MagicMock()
    mock_create_formats = unittest.mock.MagicMock()
    mock_load = unittest.mock.MagicMock(
        return_value={"files_found": 1, "files_loaded": 1}
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "get_logger",
        mock_get_logger,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "set_database_and_schema",
        mock_set_database,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "log_current_db_info",
        mock_log_db,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "create_stage_in_snowflake",
        mock_create_stage,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "create_file_formats",
        mock_create_formats,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "create_single_table_from_date_folder",
        mock_load,
    )

    result = _compute_asset(
        cosmos_material_data.cosmos_material_s3_to_snowflake
    )(context, unittest.mock.MagicMock(), snowflake)

    mock_get_logger.assert_called_once_with("cosmos_material_data_snowflake")
    mock_set_database.assert_called_once_with(
        connection,
        mock_get_logger.return_value,
        "test_database",
        "test_schema",
    )
    connection.cursor.return_value.execute.assert_called_once_with(
        "DROP STAGE IF EXISTS cosmos_material_cost_stage"
    )
    connection.cursor.return_value.close.assert_called_once_with()
    mock_log_db.assert_called_once()
    mock_create_stage.assert_called_once()
    mock_create_formats.assert_called_once()
    mock_load.assert_called_once()
    assert result.metadata == {"files_found": 1, "files_loaded": 1}


def test_snowflake_asset_fails_when_s3_folder_is_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty S3 date folder does not report a successful table load."""
    context = dagster.build_asset_context()
    snowflake = unittest.mock.MagicMock()
    connection = snowflake.get_connection.return_value.__enter__.return_value
    monkeypatch.setattr(
        cosmos_material_data.constants,
        "APAC_SNOWFLAKE_DATABASE",
        "test_database",
    )
    monkeypatch.setattr(
        cosmos_material_data.constants,
        "APAC_SNOWFLAKE_SCHEMA",
        "test_schema",
    )
    mock_get_logger = unittest.mock.MagicMock()
    mock_set_database = unittest.mock.MagicMock()
    mock_log_db = unittest.mock.MagicMock()
    mock_create_stage = unittest.mock.MagicMock()
    mock_create_formats = unittest.mock.MagicMock()
    mock_load = unittest.mock.MagicMock(
        return_value={"files_found": 0, "files_loaded": 0}
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "get_logger",
        mock_get_logger,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "set_database_and_schema",
        mock_set_database,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "log_current_db_info",
        mock_log_db,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "create_stage_in_snowflake",
        mock_create_stage,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "create_file_formats",
        mock_create_formats,
    )
    monkeypatch.setattr(
        cosmos_material_data.apac_utils,
        "create_single_table_from_date_folder",
        mock_load,
    )

    with pytest.raises(FileNotFoundError, match="No Cosmos material-cost CSV"):
        _compute_asset(cosmos_material_data.cosmos_material_s3_to_snowflake)(
            context, unittest.mock.MagicMock(), snowflake
        )

    connection.cursor.return_value.execute.assert_called_once_with(
        "DROP STAGE IF EXISTS cosmos_material_cost_stage"
    )
    connection.cursor.return_value.close.assert_called_once_with()
    mock_get_logger.assert_called_once()
    mock_set_database.assert_called_once()
    mock_log_db.assert_called_once()
    mock_create_stage.assert_called_once()
    mock_create_formats.assert_called_once()
    mock_load.assert_called_once()
