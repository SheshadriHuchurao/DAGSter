"""Unit tests for the Tariff asset module."""

import io
from pathlib import PurePosixPath
from unittest.mock import MagicMock, Mock, patch

import pandas as pd
import pytest
from snowflake.connector import DatabaseError

from dagster import build_asset_context
from sharkninja.apac_supply_chain.assets import tariff
from sharkninja.apac_supply_chain.resources import etl


def create_mock_context_tariff():
    """Create mock context for Tariff tests."""
    return build_asset_context()


def create_test_df_tariff() -> pd.DataFrame:
    """Create test DataFrame for Tariff tests."""
    return pd.DataFrame(
        {
            "Brand Name": ["Brand1", "Brand2"],
            "Product": ["Product1", "Product2"],
            "SKU": ["SKU1", "SKU2"],
        }
    )


def call_tariff_private(function_name: str, *args, **kwargs):
    """Invoke tariff private helpers via dynamic lookup for test compatibility."""
    return getattr(tariff, function_name)(*args, **kwargs)


class TestTariffFileDef:
    """Test suite for TariffFileDef class."""

    def test_init_tariff(self) -> None:
        """Validate file definition initialization."""
        path_tariff = PurePosixPath("test/path.csv")
        file_def_tariff = tariff.TariffFileDef(path_tariff)

        assert file_def_tariff.path == path_tariff
        assert file_def_tariff.extension == "csv"

    def test_s3_path_tariff(self) -> None:
        """Validate s3 path serialization."""
        path_tariff = PurePosixPath("test/path.csv")
        file_def_tariff = tariff.TariffFileDef(path_tariff)

        assert file_def_tariff.s3_path_tariff() == "test/path.csv"

    def test_file_extension_tariff(self) -> None:
        """Validate file extension accessor."""
        file_def_tariff = tariff.TariffFileDef(PurePosixPath("test/path.csv"))

        assert file_def_tariff.file_extension_tariff() == "csv"


class TestCurrentDateFolderTariff:
    """Tests for current date folder helper."""

    def test_get_current_date_folder_tariff(self) -> None:
        """Validate date folder format."""
        with patch(
            "sharkninja.apac_supply_chain.resources.etl.datetime"
        ) as mock_datetime:
            mock_now = Mock()
            mock_now.strftime.return_value = "2024-01-15-01-02-03"
            mock_datetime.datetime.now.return_value = mock_now

            result = tariff.get_current_utc_date_folder()

        assert result == "2024-01-15-01-02-03"
        mock_now.strftime.assert_called_once_with("%Y-%m-%d-%H-%M-%S")


class TestSanitizeSheetNameTariff:
    """Tests for sheet name sanitization."""

    def test_sanitize_sheet_name_tariff(self) -> None:
        """Validate sheet-name normalization."""
        assert (
            tariff.sanitize_sheet_name_with_regex(
                "Sheet Name", tariff.TARIFF_ALLOWED_SHEET_CHARS_REGEX
            )
            == "sheet_name"
        )
        assert (
            tariff.sanitize_sheet_name_with_regex(
                "Sheet-Name!@#", tariff.TARIFF_ALLOWED_SHEET_CHARS_REGEX
            )
            == "sheet_name"
        )
        assert (
            tariff.sanitize_sheet_name_with_regex(
                "_Sheet   Name_", tariff.TARIFF_ALLOWED_SHEET_CHARS_REGEX
            )
            == "sheet_name"
        )

    def test_extract_file_suffix_date_invalid_tariff(self) -> None:
        """Validate invalid suffix parsing returns None."""
        with patch(
            "sharkninja.apac_supply_chain.resources.etl.datetime"
        ) as mock_datetime:
            mock_datetime.datetime.strptime.side_effect = ValueError(
                "bad date"
            )

            result = etl.extract_trailing_yyyymmdd(
                "file_20241301.xlsx",
            )

        assert result is None


class TestSharePointHelpersTariff:
    """Tests for SharePoint helper functions."""

    def test_get_tariff_sharepoint_site_tariff(self) -> None:
        """Validate SharePoint site resolution helper."""
        context = create_mock_context_tariff()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.get_sharepoint_resource"
        ) as mock_get_resource, patch(
            "sharkninja.apac_supply_chain.assets.tariff.get_sharepoint_site"
        ) as mock_get_site:
            sharepoint_resource = Mock()
            site = Mock()
            mock_get_resource.return_value = sharepoint_resource
            mock_get_site.return_value = site

            result = call_tariff_private(
                "_get_tariff_sharepoint_site_tariff",
                context,
            )

        assert result == site
        mock_get_resource.assert_called_once_with(context)
        mock_get_site.assert_called_once_with(
            context,
            sharepoint_resource,
            tariff.TARIFF_SP_SITE_REL,
        )

    def test_get_tariff_files_tariff_success(self) -> None:
        """Validate SharePoint file filtering and ordering."""
        context = create_mock_context_tariff()
        site = Mock()

        file_old = Mock()
        file_old.name = "Global Tariff Database 2.27.26.xlsx"
        file_old.properties = {"lastModifiedDateTime": "2026-02-27T00:00:00Z"}

        file_new = Mock()
        file_new.name = "Global Tariff Database 3.17_post update.xlsx"
        file_new.properties = {"lastModifiedDateTime": "2026-03-17T00:00:00Z"}

        file_other = Mock()
        file_other.name = "Other File.xlsx"
        file_other.properties = {
            "lastModifiedDateTime": "2026-03-20T00:00:00Z"
        }

        site.drive.root.get_files.return_value.execute_query.return_value = [
            file_other,
            file_old,
            file_new,
        ]

        result = call_tariff_private("_get_tariff_files_tariff", site, context)

        assert result == [file_new, file_old]

    def test_get_tariff_files_tariff_no_match(self) -> None:
        """Validate no-match path for SharePoint files."""
        context = create_mock_context_tariff()
        site = Mock()
        site.drive.root.get_files.return_value.execute_query.return_value = []

        result = call_tariff_private("_get_tariff_files_tariff", site, context)

        assert result == []


class TestReadSheetAndWorkbookTariff:
    """Tests for reading tariff sheets/workbooks."""

    def test_read_sheet_tariff(self) -> None:
        """Validate single-sheet read workflow with header detection."""
        context = create_mock_context_tariff()
        file_stream = io.BytesIO(b"test")
        preview_df = pd.DataFrame([["x"], ["Brand Name"]])
        data_df = create_test_df_tariff()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.pd.read_excel"
        ) as mock_read_excel:
            mock_read_excel.side_effect = [preview_df, data_df]

            result = call_tariff_private(
                "_read_sheet_tariff",
                file_stream,
                "Sheet1",
                "file.xlsx",
                context,
            )

        assert result.equals(data_df)
        assert mock_read_excel.call_count == 2

    def test_read_valid_sheets_tariff(self) -> None:
        """Validate valid-sheet filtering in workbook read helper."""
        context = create_mock_context_tariff()
        file_stream = io.BytesIO(b"test")

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.pd.ExcelFile"
        ) as mock_excel_file, patch(
            "sharkninja.apac_supply_chain.assets.tariff._read_sheet_tariff"
        ) as mock_read_sheet:
            workbook = Mock()
            workbook.sheet_names = ["Sheet1", "EmptySheet", "NanSheet"]
            mock_excel_file.return_value = workbook

            valid_df = create_test_df_tariff()
            empty_df = pd.DataFrame()
            nan_df = pd.DataFrame({"a": [None, None]})
            mock_read_sheet.side_effect = [valid_df, empty_df, nan_df]

            result = call_tariff_private(
                "_read_valid_sheets_tariff",
                file_stream,
                "file.xlsx",
                context,
            )

        assert list(result.keys()) == ["Sheet1"]


class TestUploadAndProcessSheetTariff:
    """Tests for processing and uploading a single sheet."""

    def test_upload_dataframe_to_s3_tariff_success(self) -> None:
        """Validate successful upload helper behavior."""
        context = create_mock_context_tariff()
        run = tariff.TariffRun(
            context=context,
            s3_resource=Mock(),
            current_date_folder="2024-01-15",
            timestamp="20240115120000",
        )

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.upload_to_s3"
        ) as mock_upload:
            result = call_tariff_private(
                "_upload_dataframe_to_s3_tariff",
                run,
                create_test_df_tariff(),
                "base/sheet/file.csv",
                "Sheet1",
            )

        assert result is True
        mock_upload.assert_called_once()

    def test_upload_dataframe_to_s3_tariff_error(self) -> None:
        """Validate failed upload helper behavior."""
        context = create_mock_context_tariff()
        run = tariff.TariffRun(
            context=context,
            s3_resource=Mock(),
            current_date_folder="2024-01-15",
            timestamp="20240115120000",
        )

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.upload_to_s3"
        ) as mock_upload:
            mock_upload.side_effect = RuntimeError("Upload failed")
            result = call_tariff_private(
                "_upload_dataframe_to_s3_tariff",
                run,
                create_test_df_tariff(),
                "base/sheet/file.csv",
                "Sheet1",
            )

        assert result is False

    def test_process_single_sheet_tariff_success(self) -> None:
        """Validate successful single-sheet process flow."""
        context = create_mock_context_tariff()
        run = tariff.TariffRun(
            context=context,
            s3_resource=Mock(),
            current_date_folder="2024-01-15",
            timestamp="20240115120000",
        )

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.clean_dataframe"
        ) as mock_clean_dataframe, patch(
            "sharkninja.apac_supply_chain.assets.tariff.generate_s3_path"
        ) as mock_generate_s3_path, patch(
            "sharkninja.apac_supply_chain.assets.tariff._upload_dataframe_to_s3_tariff"
        ) as mock_upload_dataframe:
            mock_clean_dataframe.return_value = create_test_df_tariff()
            mock_generate_s3_path.return_value = "base/sheet/file.csv"
            mock_upload_dataframe.return_value = True

            result = call_tariff_private(
                "_process_single_sheet_tariff",
                run,
                "global_tariff.xlsx",
                "Sheet 1",
                create_test_df_tariff(),
            )

        assert result is True

    def test_process_single_sheet_tariff_no_data_columns(self) -> None:
        """Validate metadata-only sheets are skipped."""
        context = create_mock_context_tariff()
        run = tariff.TariffRun(
            context=context,
            s3_resource=Mock(),
            current_date_folder="2024-01-15",
            timestamp="20240115120000",
        )

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.clean_dataframe"
        ) as mock_clean_dataframe:
            mock_clean_dataframe.return_value = pd.DataFrame(
                {
                    "file_name": ["f.xlsx"],
                    "created_timestamp": ["2024-01-15"],
                    "sheet_name": ["Sheet1"],
                }
            )

            result = call_tariff_private(
                "_process_single_sheet_tariff",
                run,
                "global_tariff.xlsx",
                "Sheet 1",
                create_test_df_tariff(),
            )

        assert result is False


class TestSnowflakeLoadHelpersTariff:
    """Tests for S3/Snowflake load helpers."""

    def test_discover_sheet_folders_tariff_success(self) -> None:
        """Validate discovery of S3 sheet folders."""
        context = create_mock_context_tariff()
        s3_resource = Mock()
        client = Mock()
        paginator = Mock()
        s3_resource.get_client.return_value = client
        client.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {
                "CommonPrefixes": [
                    {"Prefix": "base/path/sheet1/"},
                    {"Prefix": "base/path/sheet2/"},
                ]
            }
        ]
        runtime = tariff.SnowflakeRuntime(
            context=context,
            connection=Mock(),
            s3_resource=s3_resource,
            current_date_folder="2024-01-15",
        )

        result = call_tariff_private("_discover_sheet_folders_tariff", runtime)

        assert result == ["sheet1", "sheet2"]

    def test_load_folder_to_snowflake_tariff_success(self) -> None:
        """Validate positive folder load result."""
        context = create_mock_context_tariff()
        runtime = tariff.SnowflakeRuntime(
            context=context,
            connection=Mock(),
            s3_resource=Mock(),
            current_date_folder="2024-01-15",
        )
        config = tariff.SnowflakeLoadConfig(
            stage_name="STAGE",
            s3_base_path="base/path",
            report_name="TARIFF",
        )

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.create_single_table_from_date_folder"
        ) as mock_create_single_table:
            mock_create_single_table.return_value = {"files_loaded": 2}
            result = call_tariff_private(
                "_load_folder_to_snowflake_tariff",
                runtime,
                config,
                "sheet1",
                "TABLE_NAME",
            )

        assert result is True


class TestAssetsTariff:
    """Tests for top-level asset orchestration."""

    def test_tariff_sharepoint_to_s3_success(self) -> None:
        """Validate happy-path SharePoint-to-S3 asset behavior."""
        context = create_mock_context_tariff()
        s3_resource = Mock()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.datetime"
        ) as mock_datetime, patch(
            "sharkninja.apac_supply_chain.assets.tariff.load_dotenv"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_sharepoint_site_tariff"
        ) as mock_get_site, patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_files_tariff"
        ) as mock_get_files, patch(
            "sharkninja.apac_supply_chain.assets.tariff.download_sharepoint_file"
        ) as mock_download_file, patch(
            "sharkninja.apac_supply_chain.assets.tariff._read_valid_sheets_tariff"
        ) as mock_read_sheets, patch(
            "sharkninja.apac_supply_chain.assets.tariff._process_single_sheet_tariff"
        ) as mock_process_sheet:
            dt_now = Mock()
            dt_now.strftime.return_value = "20240115120000"
            mock_datetime.datetime.now.return_value = dt_now

            latest_file = Mock()
            latest_file.name = "Global Tariff Database 3.17_post update.xlsx"
            mock_get_site.return_value = Mock()
            mock_get_files.return_value = [latest_file]
            mock_download_file.return_value = io.BytesIO(b"test")
            mock_read_sheets.return_value = {"Sheet1": create_test_df_tariff()}
            mock_process_sheet.return_value = True

            tariff.tariff_sharepoint_to_s3(context, s3_resource)

        mock_get_site.assert_called_once_with(context)
        mock_get_files.assert_called_once()
        mock_process_sheet.assert_called_once()

    def test_tariff_sharepoint_to_s3_no_file(self) -> None:
        """Validate no-file short-circuit in SharePoint-to-S3 asset."""
        context = create_mock_context_tariff()
        s3_resource = Mock()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.load_dotenv"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_sharepoint_site_tariff"
        ) as mock_get_site, patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_files_tariff"
        ) as mock_get_files:
            mock_get_site.return_value = Mock()
            mock_get_files.return_value = []

            tariff.tariff_sharepoint_to_s3(context, s3_resource)

        mock_get_site.assert_called_once_with(context)
        mock_get_files.assert_called_once()

    def test_tariff_sharepoint_to_s3_no_valid_sheets(self) -> None:
        """Validate no-valid-sheet short-circuit in SharePoint-to-S3 asset."""
        context = create_mock_context_tariff()
        s3_resource = Mock()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.load_dotenv"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_sharepoint_site_tariff"
        ) as mock_get_site, patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_files_tariff"
        ) as mock_get_files, patch(
            "sharkninja.apac_supply_chain.assets.tariff.download_sharepoint_file"
        ) as mock_download_file, patch(
            "sharkninja.apac_supply_chain.assets.tariff._read_valid_sheets_tariff"
        ) as mock_read_sheets:
            latest_file = Mock()
            latest_file.name = "Global Tariff Database 3.17_post update.xlsx"
            mock_get_site.return_value = Mock()
            mock_get_files.return_value = [latest_file]
            mock_download_file.return_value = io.BytesIO(b"test")
            mock_read_sheets.return_value = {}

            tariff.tariff_sharepoint_to_s3(context, s3_resource)

        mock_read_sheets.assert_called_once()

    def test_tariff_sharepoint_to_s3_skipped_sheet(self) -> None:
        """Validate skipped-sheet branch in SharePoint-to-S3 asset."""
        context = create_mock_context_tariff()
        s3_resource = Mock()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.datetime"
        ) as mock_datetime, patch(
            "sharkninja.apac_supply_chain.assets.tariff.load_dotenv"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_sharepoint_site_tariff"
        ) as mock_get_site, patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_files_tariff"
        ) as mock_get_files, patch(
            "sharkninja.apac_supply_chain.assets.tariff.download_sharepoint_file"
        ) as mock_download_file, patch(
            "sharkninja.apac_supply_chain.assets.tariff._read_valid_sheets_tariff"
        ) as mock_read_sheets, patch(
            "sharkninja.apac_supply_chain.assets.tariff._process_single_sheet_tariff"
        ) as mock_process_sheet:
            dt_now = Mock()
            dt_now.strftime.return_value = "20240115120000"
            mock_datetime.datetime.now.return_value = dt_now

            latest_file = Mock()
            latest_file.name = "Global Tariff Database 3.17_post update.xlsx"
            mock_get_site.return_value = Mock()
            mock_get_files.return_value = [latest_file]
            mock_download_file.return_value = io.BytesIO(b"test")
            mock_read_sheets.return_value = {"Sheet1": create_test_df_tariff()}
            mock_process_sheet.return_value = False

            tariff.tariff_sharepoint_to_s3(context, s3_resource)

        mock_process_sheet.assert_called_once()

    def test_tariff_s3_to_snowflake_asset_calls_loader(self) -> None:
        """Validate tariff_s3_to_snowflake delegates to shared loader."""
        context = create_mock_context_tariff()
        s3_resource = Mock()
        snowflake = Mock()
        run_folder = "2026-06-09-14-47-16"

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.load_dotenv"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._load_tariff_to_snowflake"
        ) as mock_load_tariff:
            tariff.tariff_s3_to_snowflake(
                context,
                s3_resource,
                snowflake,
                run_folder,
            )

        mock_load_tariff.assert_called_once()
        passed_config = mock_load_tariff.call_args.args[3]
        assert passed_config.report_name == "TARIFF"
        assert passed_config.table_prefix == tariff.TARIFF_SF_TABLE_PREFIX
        assert (
            mock_load_tariff.call_args.kwargs["current_date_folder_override"]
            == run_folder
        )

    def test_tariff_history_s3_to_snowflake_asset_calls_loader(self) -> None:
        """Validate tariff_history_s3_to_snowflake delegates to shared loader."""
        context = create_mock_context_tariff()
        s3_resource = Mock()
        snowflake = Mock()
        run_folder = "2026-06-09-14-47-16"

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.load_dotenv"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._load_tariff_to_snowflake"
        ) as mock_load_tariff:
            tariff.tariff_history_s3_to_snowflake(
                context,
                s3_resource,
                snowflake,
                run_folder,
            )

        mock_load_tariff.assert_called_once()
        passed_config = mock_load_tariff.call_args.args[3]
        assert passed_config.report_name == "TARIFF_HISTORY"
        assert passed_config.fixed_folder == "all_files"
        assert (
            mock_load_tariff.call_args.kwargs["current_date_folder_override"]
            == run_folder
        )


class TestSetupErrorHandlingTariff:
    """Test handling for setup exceptions in Snowflake orchestration."""

    @staticmethod
    def _build_snowflake_mock_tariff() -> Mock:
        """Build a snowflake mock with context-manager behavior."""
        snowflake = Mock()
        connection = Mock()
        snowflake.get_connection.return_value = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = (
            connection
        )
        snowflake.get_connection.return_value.__exit__.return_value = None
        return snowflake

    def test_load_tariff_to_snowflake_stage_error(self) -> None:
        """Validate stage-creation error handling path."""
        context = create_mock_context_tariff()
        s3_resource = Mock()
        snowflake = self._build_snowflake_mock_tariff()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.get_current_utc_date_folder"
        ) as mock_date_folder, patch(
            "sharkninja.apac_supply_chain.assets.tariff.log_current_db_info"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.set_database_and_schema"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.create_stage_in_snowflake"
        ) as mock_create_stage:
            mock_date_folder.return_value = "2024-01-15"
            mock_create_stage.side_effect = DatabaseError("stage error")

            config = tariff.SnowflakeLoadConfig(
                stage_name="STAGE",
                s3_base_path="base/path",
                report_name="TARIFF",
                table_prefix="TARIFF_",
            )

            call_tariff_private(
                "_load_tariff_to_snowflake",
                context,
                s3_resource,
                snowflake,
                config,
            )

        mock_create_stage.assert_called_once()

    def test_load_tariff_to_snowflake_fixed_folder_no_files(self) -> None:
        """Validate fixed-folder path when no files are loaded."""
        context = create_mock_context_tariff()
        s3_resource = Mock()
        snowflake = self._build_snowflake_mock_tariff()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.get_current_utc_date_folder"
        ) as mock_date_folder, patch(
            "sharkninja.apac_supply_chain.assets.tariff.log_current_db_info"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.set_database_and_schema"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.create_stage_in_snowflake"
        ) as mock_create_stage, patch(
            "sharkninja.apac_supply_chain.assets.tariff.create_file_formats"
        ) as mock_create_formats, patch(
            "sharkninja.apac_supply_chain.assets.tariff._load_folder_to_snowflake_tariff"
        ) as mock_load_folder:
            mock_date_folder.return_value = "2024-01-15"
            mock_load_folder.return_value = False

            config = tariff.SnowflakeLoadConfig(
                stage_name="STAGE",
                s3_base_path="base/path",
                report_name="TARIFF_HISTORY",
                table_name="table_name",
                fixed_folder="all_files",
            )

            call_tariff_private(
                "_load_tariff_to_snowflake",
                context,
                s3_resource,
                snowflake,
                config,
            )

        mock_create_stage.assert_called_once()
        mock_create_formats.assert_called_once()
        mock_load_folder.assert_called_once()

    def test_load_tariff_to_snowflake_dynamic_counts(self) -> None:
        """Validate dynamic-folder loaded/failed counter path."""
        context = create_mock_context_tariff()
        s3_resource = Mock()
        snowflake = self._build_snowflake_mock_tariff()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.get_current_utc_date_folder"
        ) as mock_date_folder, patch(
            "sharkninja.apac_supply_chain.assets.tariff.log_current_db_info"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.set_database_and_schema"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.create_stage_in_snowflake"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.create_file_formats"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._load_folder_to_snowflake_tariff"
        ) as mock_load_folder, patch(
            "sharkninja.apac_supply_chain.assets.tariff._discover_sheet_folders_tariff"
        ) as mock_discover_folders:
            mock_date_folder.return_value = "2024-01-15"
            mock_discover_folders.return_value = ["sheet1", "sheet2"]
            mock_load_folder.side_effect = [True, False]

            config = tariff.SnowflakeLoadConfig(
                stage_name="STAGE",
                s3_base_path="base/path",
                report_name="TARIFF",
                table_prefix="TARIFF_",
            )

            call_tariff_private(
                "_load_tariff_to_snowflake",
                context,
                s3_resource,
                snowflake,
                config,
            )

        assert mock_load_folder.call_count == 2

    def test_load_tariff_to_snowflake_missing_table_prefix_raises(
        self,
    ) -> None:
        """Validate ValueError when dynamic load config omits table prefix."""
        context = create_mock_context_tariff()
        s3_resource = Mock()
        snowflake = self._build_snowflake_mock_tariff()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.get_current_utc_date_folder"
        ) as mock_date_folder, patch(
            "sharkninja.apac_supply_chain.assets.tariff.log_current_db_info"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.set_database_and_schema"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.create_stage_in_snowflake"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff.create_file_formats"
        ):
            mock_date_folder.return_value = "2024-01-15"

            config = tariff.SnowflakeLoadConfig(
                stage_name="STAGE",
                s3_base_path="base/path",
                report_name="TARIFF",
            )

            with pytest.raises(ValueError, match="table_prefix is required"):
                call_tariff_private(
                    "_load_tariff_to_snowflake",
                    context,
                    s3_resource,
                    snowflake,
                    config,
                )


class TestTariffHistoryAssets:
    """Tests for tariff history asset flow."""

    def test_tariff_history_sharepoint_to_s3_no_files(self) -> None:
        """Validate history asset no-file short-circuit path."""
        context = create_mock_context_tariff()
        s3_resource = Mock()

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.load_dotenv"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_sharepoint_site_tariff"
        ) as mock_get_site, patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_files_tariff"
        ) as mock_get_files:
            mock_get_site.return_value = Mock()
            mock_get_files.return_value = []

            tariff.tariff_history_sharepoint_to_s3(context, s3_resource)

        mock_get_files.assert_called_once()

    def test_tariff_history_sharepoint_to_s3_no_history_rows(self) -> None:
        """Validate history asset no-valid-rows short-circuit path."""
        context = create_mock_context_tariff()
        s3_resource = Mock()
        file_obj = Mock()
        file_obj.name = "Global Tariff Database 3.17_post update.xlsx"
        file_obj.properties = {"lastModifiedDateTime": "2026-03-17T00:00:00Z"}

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.load_dotenv"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_sharepoint_site_tariff"
        ) as mock_get_site, patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_files_tariff"
        ) as mock_get_files, patch(
            "sharkninja.apac_supply_chain.assets.tariff.download_sharepoint_file"
        ) as mock_download, patch(
            "sharkninja.apac_supply_chain.assets.tariff._read_valid_sheets_tariff"
        ) as mock_read_valid:
            mock_get_site.return_value = Mock()
            mock_get_files.return_value = [file_obj]
            mock_download.return_value = io.BytesIO(b"test")
            mock_read_valid.return_value = {}

            tariff.tariff_history_sharepoint_to_s3(context, s3_resource)

        mock_read_valid.assert_called_once()

    def test_tariff_history_sharepoint_to_s3_success(self) -> None:
        """Validate successful history aggregation and upload path."""
        context = create_mock_context_tariff()
        s3_resource = Mock()

        file_obj = Mock()
        file_obj.name = "Global Tariff Database 3.17_post update.xlsx"
        file_obj.properties = {"lastModifiedDateTime": "2026-03-17T00:00:00Z"}

        with patch(
            "sharkninja.apac_supply_chain.assets.tariff.datetime"
        ) as mock_datetime, patch(
            "sharkninja.apac_supply_chain.assets.tariff.load_dotenv"
        ), patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_sharepoint_site_tariff"
        ) as mock_get_site, patch(
            "sharkninja.apac_supply_chain.assets.tariff._get_tariff_files_tariff"
        ) as mock_get_files, patch(
            "sharkninja.apac_supply_chain.assets.tariff.download_sharepoint_file"
        ) as mock_download, patch(
            "sharkninja.apac_supply_chain.assets.tariff._read_valid_sheets_tariff"
        ) as mock_read_valid, patch(
            "sharkninja.apac_supply_chain.assets.tariff.clean_dataframe"
        ) as mock_clean_dataframe, patch(
            "sharkninja.apac_supply_chain.assets.tariff.generate_s3_path"
        ) as mock_generate_s3_path, patch(
            "sharkninja.apac_supply_chain.assets.tariff._upload_dataframe_to_s3_tariff"
        ) as mock_upload:
            dt_now = Mock()
            dt_now.strftime.return_value = "20240115120000"
            mock_datetime.datetime.now.return_value = dt_now

            mock_get_site.return_value = Mock()
            mock_get_files.return_value = [file_obj]
            mock_download.return_value = io.BytesIO(b"test")
            mock_read_valid.return_value = {"Sheet1": create_test_df_tariff()}
            mock_clean_dataframe.return_value = create_test_df_tariff()
            mock_generate_s3_path.return_value = "history/all_files/file.csv"
            mock_upload.return_value = True

            tariff.tariff_history_sharepoint_to_s3(context, s3_resource)

        mock_upload.assert_called_once()
