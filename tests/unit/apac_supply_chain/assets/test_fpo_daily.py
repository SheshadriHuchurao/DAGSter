"""Unit tests for FPO Daily assets."""

import io
from pathlib import PurePosixPath
from unittest.mock import MagicMock, Mock, patch

import pandas as pd
import pytest

from dagster import build_asset_context
from sharkninja.apac_supply_chain.assets.fpo_daily import (
    FILES_IN_PROGRESS,
    PROCESSED_FILES_TRACKER,
    FpoDailyFileDef,
    _build_s3_path_with_month,
    _copy_into_table_with_filename,
    _extract_month_from_filename,
    _filter_unprocessed_files,
    _get_all_s3_files,
    _get_files_from_daily_folder,
    _get_loaded_files_from_snowflake,
    _get_processed_files_from_s3,
    _get_sharepoint_daily_folder,
    _load_data_to_table,
    _mark_file_as_processed,
    _process_all_files,
    _process_single_file,
    _read_excel_to_dataframe,
    _setup_snowflake_objects,
    _standardize_dataframe_columns,
    _upload_csv_to_s3,
    fpo_daily_s3_to_snowflake,
    fpo_daily_sharepoint_to_s3,
)


class TestFpoDailyFileDef:
    """Test FpoDailyFileDef class."""

    def test_init(self) -> None:
        """Test FpoDailyFileDef initialization."""
        path = PurePosixPath("test/path/file.csv")
        file_def = FpoDailyFileDef(path)
        assert file_def.path == path
        assert file_def.extension == "csv"


class TestExtractMonthFromFilename:
    """Test _extract_month_from_filename function."""

    def test_extract_with_hyphen(self) -> None:
        """Test extraction with hyphen separator."""
        result = _extract_month_from_filename("report_2024-11-15.xlsx")
        assert result == "2024-11"

    def test_extract_with_underscore(self) -> None:
        """Test extraction with underscore separator."""
        result = _extract_month_from_filename("report_2024_11_15.xlsx")
        assert result == "2024-11"

    def test_extract_no_separator(self) -> None:
        """Test extraction without separator."""
        result = _extract_month_from_filename("report_20241115.xlsx")
        assert result == "2024-11"

    def test_extract_no_match(self) -> None:
        """Test extraction when no date found."""
        result = _extract_month_from_filename("report.xlsx")
        assert result == "unknown"


class TestStandardizeDataframeColumns:
    """Test _standardize_dataframe_columns function."""

    def test_all_columns_present(self) -> None:
        """Test when all expected columns are present."""
        # Create dataframe with subset of actual expected columns
        df = pd.DataFrame(
            {
                "item": ["item1", "item2"],
                "model_family": ["fam1", "fam2"],
                "supplier_nickname": ["sup1", "sup2"],
            }
        )
        context = MagicMock()

        result = _standardize_dataframe_columns(df, context)

        # Should have all 51 expected columns
        assert len(result.columns) == 51
        assert "item" in result.columns
        assert "file_name" in result.columns

    def test_missing_columns_added(self) -> None:
        """Test when columns are missing."""
        # Create dataframe with only one column
        df = pd.DataFrame({"item": ["item1", "item2"]})
        context = MagicMock()

        result = _standardize_dataframe_columns(df, context)

        # Should have all 51 expected columns
        assert len(result.columns) == 51
        assert result["item"].tolist() == ["item1", "item2"]
        # Missing columns should be NaN
        assert result["model_family"].isnull().all()
        context.log.info.assert_called_once()


class TestGetProcessedFilesFromS3:
    """Test _get_processed_files_from_s3 function."""

    def test_get_processed_files_success(self) -> None:
        """Test successful retrieval of processed files."""
        s3_resource = MagicMock()
        s3_client = MagicMock()
        s3_resource.get_client.return_value = s3_client

        paginator = MagicMock()
        s3_client.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "path/2024-11/file1.csv"},
                    {"Key": "path/2024-11/file+2.csv"},
                    {"Key": "path/2024-11/file3.csv"},
                ]
            }
        ]

        context = MagicMock()
        result = _get_processed_files_from_s3(s3_resource, context)

        assert "file1.csv" in result
        assert "file3.csv" in result
        assert "file+2.csv" not in result

    def test_get_processed_files_exception(self) -> None:
        """Test exception handling."""
        s3_resource = MagicMock()
        s3_client = MagicMock()
        s3_resource.get_client.return_value = s3_client
        s3_client.get_paginator.side_effect = Exception("S3 error")

        context = MagicMock()
        result = _get_processed_files_from_s3(s3_resource, context)

        assert result == set()
        context.log.warning.assert_called_once()


class TestMarkFileAsProcessed:
    """Test _mark_file_as_processed function."""

    def test_mark_file_as_processed(self) -> None:
        """Test marking file as processed."""
        PROCESSED_FILES_TRACKER.clear()
        _mark_file_as_processed("test_file.csv")
        assert "test_file.csv" in PROCESSED_FILES_TRACKER
        PROCESSED_FILES_TRACKER.clear()


class TestGetSharepointDailyFolder:
    """Test _get_sharepoint_daily_folder function."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.get_sharepoint_site")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.get_sharepoint_resource"
    )
    def test_get_folder_success(
        self,
        _mock_get_resource: Mock,
        mock_get_site: Mock,
    ) -> None:
        """Test successful folder retrieval."""
        context = MagicMock()
        mock_site = MagicMock()
        mock_get_site.return_value = mock_site

        documents = MagicMock()
        mock_site.lists = {"Documents": documents}

        root_folder = MagicMock()
        root_folder.name = "General"
        documents.drive.root.get_folders.return_value.execute_query.return_value = [
            root_folder
        ]

        power_bi_folder = MagicMock()
        root_folder.get_by_path.return_value.get.return_value.execute_query.return_value = (
            power_bi_folder
        )

        daily_folder = MagicMock()
        power_bi_folder.get_by_path.return_value.get.return_value.execute_query.return_value = (
            daily_folder
        )

        result = _get_sharepoint_daily_folder(context)

        assert result == daily_folder

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.get_sharepoint_site")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.get_sharepoint_resource"
    )
    def test_get_folder_not_found(
        self,
        _mock_get_resource: Mock,
        mock_get_site: Mock,
    ) -> None:
        """Test folder not found error."""
        context = MagicMock()
        mock_site = MagicMock()
        mock_get_site.return_value = mock_site

        documents = MagicMock()
        mock_site.lists = {"Documents": documents}
        documents.drive.root.get_folders.return_value.execute_query.return_value = (
            []
        )

        with pytest.raises(ValueError):
            _get_sharepoint_daily_folder(context)


class TestGetFilesFromDailyFolder:
    """Test _get_files_from_daily_folder function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.FPO_DAILY_PROCESS_LATEST_ONLY",
        False,
    )
    def test_get_all_files(self) -> None:
        """Test getting all files."""
        context = MagicMock()
        daily_folder = MagicMock()
        file1 = MagicMock()
        file2 = MagicMock()
        daily_folder.get_files.return_value.execute_query.return_value = [
            file1,
            file2,
        ]

        result = _get_files_from_daily_folder(context, daily_folder)

        assert len(result) == 2

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.FPO_DAILY_PROCESS_LATEST_ONLY",
        True,
    )
    def test_get_latest_file_only(self) -> None:
        """Test getting latest file only."""
        context = MagicMock()
        daily_folder = MagicMock()
        file1 = MagicMock()
        file1.name = "file_2024-11-01.xlsx"
        file2 = MagicMock()
        file2.name = "file_2024-11-15.xlsx"
        daily_folder.get_files.return_value.execute_query.return_value = [
            file1,
            file2,
        ]

        result = _get_files_from_daily_folder(context, daily_folder)

        assert len(result) == 1
        assert result[0].name == "file_2024-11-15.xlsx"


class TestFilterUnprocessedFiles:
    """Test _filter_unprocessed_files function."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.sanitize_name")
    def test_filter_files(self, mock_sanitize: Mock) -> None:
        """Test filtering unprocessed files."""
        context = MagicMock()
        file1 = MagicMock()
        file1.name = "new_file.xlsx"
        file2 = MagicMock()
        file2.name = "old_file.xlsx"

        mock_sanitize.side_effect = lambda x: x
        processed = {"old_file.csv"}

        unprocessed, skipped = _filter_unprocessed_files(
            [file1, file2], processed, context
        )

        assert len(unprocessed) == 1
        assert skipped == 1


class TestReadExcelToDataframe:
    """Test _read_excel_to_dataframe function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.download_sharepoint_file"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.pd.read_excel")
    def test_read_excel_success(
        self, mock_read_excel: Mock, mock_download: Mock
    ) -> None:
        """Test successful Excel reading."""
        context = MagicMock()
        file = MagicMock()
        file.name = "test.xlsx"

        file_stream = io.BytesIO(b"test data")
        mock_download.return_value = file_stream

        df = pd.DataFrame({"col1": [1, 2]})
        mock_read_excel.return_value = df

        success, _df, row_count = _read_excel_to_dataframe(file, context)

        assert success is True
        assert row_count == 2

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.download_sharepoint_file"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.time.sleep")
    def test_read_excel_empty_df(
        self, _mock_sleep: Mock, mock_download: Mock
    ) -> None:
        """Test empty dataframe handling."""
        context = MagicMock()
        file = MagicMock()
        file.name = "test.xlsx"

        mock_download.return_value = None

        success, _df, row_count = _read_excel_to_dataframe(file, context)

        assert success is False
        assert row_count == 0


class TestBuildS3PathWithMonth:
    """Test _build_s3_path_with_month function."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.sanitize_name")
    def test_build_path(self, mock_sanitize: Mock) -> None:
        """Test building S3 path."""
        mock_sanitize.return_value = "test_file.xlsx"
        result = _build_s3_path_with_month("test file.xlsx", "2024-11")

        assert "2024-11" in result
        assert result.endswith(".csv")


class TestUploadCsvToS3:
    """Test _upload_csv_to_s3 function."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.upload_to_s3")
    def test_upload_success(self, mock_upload: Mock) -> None:
        """Test successful upload."""
        s3_resource = MagicMock()
        csv_bytes = io.BytesIO(b"test")
        context = MagicMock()

        result = _upload_csv_to_s3(
            s3_resource, "test/path.csv", csv_bytes, context
        )

        assert result is True
        mock_upload.assert_called_once()

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.upload_to_s3")
    def test_upload_failure(self, mock_upload: Mock) -> None:
        """Test upload failure."""
        mock_upload.side_effect = Exception("Upload error")
        s3_resource = MagicMock()
        csv_bytes = io.BytesIO(b"test")
        context = MagicMock()

        result = _upload_csv_to_s3(
            s3_resource, "test/path.csv", csv_bytes, context
        )

        assert result is False


class TestProcessSingleFile:
    """Test _process_single_file function."""

    def test_process_invalid_extension(self) -> None:
        """Test processing file with invalid extension."""
        file = MagicMock()
        file.name = "test.txt"
        s3_resource = MagicMock()
        context = MagicMock()

        result = _process_single_file(file, s3_resource, context)

        assert result is False

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._read_excel_to_dataframe"
    )
    def test_process_file_already_in_progress(self, _mock_read: Mock) -> None:
        """Test processing file already in progress."""
        FILES_IN_PROGRESS.clear()
        PROCESSED_FILES_TRACKER.clear()

        file = MagicMock()
        file.name = "test.xlsx"
        s3_resource = MagicMock()
        context = MagicMock()

        FILES_IN_PROGRESS.add("test.xlsx")

        result = _process_single_file(file, s3_resource, context)

        assert result is False
        FILES_IN_PROGRESS.clear()


class TestProcessAllFiles:
    """Test _process_all_files function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._process_single_file"
    )
    def test_process_all_files(self, mock_process: Mock) -> None:
        """Test processing all files."""
        mock_process.return_value = True
        files = [MagicMock(), MagicMock()]
        s3_resource = MagicMock()
        context = MagicMock()

        processed, failed = _process_all_files(files, s3_resource, context)

        assert processed == 2
        assert failed == 0


class TestGetAllS3Files:
    """Test _get_all_s3_files function."""

    def test_get_files_success(self) -> None:
        """Test successful file retrieval."""
        s3_resource = MagicMock()
        s3_client = MagicMock()
        s3_resource.get_client.return_value = s3_client

        s3_client.list_objects_v2.return_value = {
            "Contents": [
                {
                    "Key": "apac_supply_chain/fpo/daily_file/2024-11/file1.csv",
                    "LastModified": "2024-11-01",
                },
                {
                    "Key": "apac_supply_chain/fpo/daily_file/2024-11/file 2.csv",
                    "LastModified": "2024-11-02",
                },
            ]
        }

        context = MagicMock()
        result = _get_all_s3_files(s3_resource, context)

        # Only file1.csv should be returned (file 2.csv has space, gets filtered)
        assert len(result) == 1

    def test_get_files_no_contents(self) -> None:
        """Test when no files found."""
        s3_resource = MagicMock()
        s3_client = MagicMock()
        s3_resource.get_client.return_value = s3_client
        s3_client.list_objects_v2.return_value = {}

        context = MagicMock()
        result = _get_all_s3_files(s3_resource, context)

        assert not result


class TestGetLoadedFilesFromSnowflake:
    """Test _get_loaded_files_from_snowflake function."""

    def test_get_loaded_files_success(self) -> None:
        """Test successful retrieval."""
        context = MagicMock()
        connection = MagicMock()
        cursor = MagicMock()
        connection.cursor.return_value = cursor

        cursor.fetchall.side_effect = [
            [("file_name", "VARCHAR")],
            [("file1.csv",), ("file2.csv",)],
        ]

        result = _get_loaded_files_from_snowflake(context, connection)

        assert "file1.csv" in result
        assert "file2.csv" in result

    def test_get_loaded_files_missing_column(self) -> None:
        """Test when file_name column is missing."""
        context = MagicMock()
        connection = MagicMock()
        cursor = MagicMock()
        connection.cursor.return_value = cursor

        cursor.fetchall.return_value = [("other_column", "VARCHAR")]

        result = _get_loaded_files_from_snowflake(context, connection)

        assert result == set()

    def test_get_loaded_files_table_not_exists(self) -> None:
        """Test when table doesn't exist."""
        context = MagicMock()
        connection = MagicMock()
        cursor = MagicMock()
        connection.cursor.return_value = cursor

        cursor.execute.side_effect = Exception("Table not found")

        result = _get_loaded_files_from_snowflake(context, connection)

        assert result == set()


class TestCopyIntoTableWithFilename:
    """Test _copy_into_table_with_filename function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.FPO_DAILY_EXPECTED_COLUMNS"
    )
    def test_copy_into_table(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self, mock_columns: Mock
    ) -> None:
        """Test copying data into table."""
        mock_columns.__iter__.return_value = iter(
            ["col1", "col2", "file_name", "created_timestamp"]
        )
        context = MagicMock()
        connection = MagicMock()
        cursor = MagicMock()
        connection.cursor.return_value = cursor

        cursor.fetchall.return_value = [("status", 100)]

        _copy_into_table_with_filename(
            context,
            connection,
            "test_table",
            "@stage/path",
            "csv_format",
            "test.csv",
        )

        cursor.execute.assert_called_once()
        context.log.info.assert_called()


class TestSetupSnowflakeObjects:
    """Test _setup_snowflake_objects function."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.create_file_formats")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.create_stage_in_snowflake"
    )
    def test_setup_success(
        self, mock_create_stage: Mock, mock_create_formats: Mock
    ) -> None:
        """Test successful setup."""
        stage_params = MagicMock()
        file_format_params = MagicMock()
        context = MagicMock()

        result = _setup_snowflake_objects(
            stage_params, file_format_params, context
        )

        assert result is True
        mock_create_stage.assert_called_once_with(stage_params)
        mock_create_formats.assert_called_once_with(file_format_params)

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.create_stage_in_snowflake"
    )
    def test_setup_failure(self, mock_create_stage: Mock) -> None:
        """Test setup failure."""
        mock_create_stage.side_effect = Exception("Stage error")
        stage_params = MagicMock()
        file_format_params = MagicMock()
        context = MagicMock()

        result = _setup_snowflake_objects(
            stage_params, file_format_params, context
        )

        assert result is False
        context.log.error.assert_called_once()


class TestLoadDataToTable:
    """Test _load_data_to_table function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._copy_into_table_with_filename"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.create_table_with_columns"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._get_loaded_files_from_snowflake"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_daily._get_all_s3_files")
    def test_load_data_success(
        self,
        mock_get_s3: Mock,
        mock_get_loaded: Mock,
        mock_create_table: Mock,
        mock_copy: Mock,
    ) -> None:
        """Test successful data loading."""
        context = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        mock_get_s3.return_value = [
            ("2024-11/file1.csv", "2024-11-01"),
            ("2024-11/file2.csv", "2024-11-02"),
        ]
        mock_get_loaded.return_value = {"file1.csv"}

        result = _load_data_to_table(context, connection, s3_resource)

        assert result is True
        mock_create_table.assert_called_once()
        mock_copy.assert_called_once()

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily._get_all_s3_files")
    def test_load_data_no_files(self, mock_get_s3: Mock) -> None:
        """Test when no files in S3."""
        context = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        mock_get_s3.return_value = []

        result = _load_data_to_table(context, connection, s3_resource)

        assert result is False

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._get_loaded_files_from_snowflake"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_daily._get_all_s3_files")
    def test_load_data_all_loaded(
        self, mock_get_s3: Mock, mock_get_loaded: Mock
    ) -> None:
        """Test when all files already loaded."""
        context = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        mock_get_s3.return_value = [("2024-11/file1.csv", "2024-11-01")]
        mock_get_loaded.return_value = {"file1.csv"}

        result = _load_data_to_table(context, connection, s3_resource)

        assert result is True


class TestFpoDailySharepointToS3:
    """Test fpo_daily_sharepoint_to_s3 asset."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily._process_all_files")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._filter_unprocessed_files"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._get_files_from_daily_folder"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._get_sharepoint_daily_folder"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._get_processed_files_from_s3"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.load_dotenv")
    def test_sharepoint_to_s3_success(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        _mock_load_dotenv: Mock,
        mock_get_processed: Mock,
        mock_get_daily_folder: Mock,
        mock_get_files: Mock,
        mock_filter: Mock,
        mock_process: Mock,
    ) -> None:
        """Test successful SharePoint to S3 transfer."""
        context = build_asset_context()
        s3_resource = MagicMock()

        mock_get_processed.return_value = {"old_file.csv"}
        mock_get_daily_folder.return_value = MagicMock()
        mock_file1 = MagicMock()
        mock_file1.name = "file1.xlsx"
        mock_file2 = MagicMock()
        mock_file2.name = "file2.xlsx"
        mock_get_files.return_value = [mock_file1, mock_file2]
        mock_filter.return_value = ([mock_file1], 1)
        mock_process.return_value = (1, 0)

        fpo_daily_sharepoint_to_s3(context, s3_resource)

        mock_process.assert_called_once()


class TestFpoDailyS3ToSnowflake:
    """Test fpo_daily_s3_to_snowflake asset."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily._load_data_to_table")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._setup_snowflake_objects"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.set_database_and_schema"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.load_dotenv")
    def test_s3_to_snowflake_success(
        self,
        _mock_load_dotenv: Mock,
        mock_set_db: Mock,
        mock_setup: Mock,
        mock_load: Mock,
    ) -> None:
        """Test successful S3 to Snowflake transfer."""
        context = build_asset_context()
        s3_resource = MagicMock()
        snowflake = MagicMock()
        connection = MagicMock()

        snowflake.get_connection.return_value.__enter__.return_value = (
            connection
        )
        mock_setup.return_value = True
        mock_load.return_value = True

        fpo_daily_s3_to_snowflake(context, s3_resource, snowflake)

        mock_set_db.assert_called_once()
        mock_setup.assert_called_once()
        mock_load.assert_called_once()

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._setup_snowflake_objects"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.set_database_and_schema"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.load_dotenv")
    def test_s3_to_snowflake_setup_failure(
        self,
        _mock_load_dotenv: Mock,
        _mock_set_db: Mock,
        mock_setup: Mock,
    ) -> None:
        """Test setup failure raises error."""
        context = build_asset_context()
        s3_resource = MagicMock()
        snowflake = MagicMock()
        connection = MagicMock()

        snowflake.get_connection.return_value.__enter__.return_value = (
            connection
        )
        mock_setup.return_value = False

        with pytest.raises(
            RuntimeError, match="Failed to setup Snowflake objects"
        ):
            fpo_daily_s3_to_snowflake(context, s3_resource, snowflake)

    @patch("sharkninja.apac_supply_chain.assets.fpo_daily._load_data_to_table")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily._setup_snowflake_objects"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_daily.set_database_and_schema"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_daily.load_dotenv")
    def test_s3_to_snowflake_load_failure(
        self,
        _mock_load_dotenv: Mock,
        _mock_set_db: Mock,
        mock_setup: Mock,
        mock_load: Mock,
    ) -> None:
        """Test load failure raises error."""
        context = build_asset_context()
        s3_resource = MagicMock()
        snowflake = MagicMock()
        connection = MagicMock()

        snowflake.get_connection.return_value.__enter__.return_value = (
            connection
        )
        mock_setup.return_value = True
        mock_load.return_value = False

        with pytest.raises(RuntimeError, match="Failed to load data"):
            fpo_daily_s3_to_snowflake(context, s3_resource, snowflake)
