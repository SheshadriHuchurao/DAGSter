# pylint: disable=protected-access,too-many-lines
"""Comprehensive unit tests for utils module with 100% coverage."""

import datetime
import io
import logging
import zipfile
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, call, patch

import pandas as pd
import pytest
import requests

from dagster import AssetExecutionContext
from sharkninja.apac_supply_chain.resources.utils import (
    FileFormatParams,
    SharePointCATHelper,
    StageParams,
    TableParams,
    _snowflake_table_exists,
    build_table_name,
    clean_dataframe,
    create_file_formats,
    create_single_table_from_date_folder,
    create_stage,
    create_stage_in_snowflake,
    create_table_from_all_file,
    create_table_from_all_file_with_columns,
    download_sharepoint_file,
    generate_s3_flat_path,
    generate_s3_path,
    get_all_s3_file_names,
    get_cat_sharepoint_helper,
    get_latest_s3_file_name,
    get_logger,
    get_processed_csv_files_from_s3,
    get_s3_csv_files_with_timestamps,
    get_sharepoint_resource,
    get_sharepoint_site,
    log_current_db_info,
    parse_bytes_to_dataframe,
    parse_file_to_dataframe,
    parse_zip_to_dataframe,
    rename_duplicate_columns,
    replace_excel_extension_with_csv,
    retry_on_transient_errors,
    sanitize_name,
    set_database_and_schema,
    unpivot_date_columns,
)


class TestSharePointCATHelper:
    """Test cases for SharePointCATHelper class."""

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_sharepoint_resource"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.get_sharepoint_site")
    def test_initialization(
        self, mock_get_site: Any, mock_get_resource: Any
    ) -> None:
        """Test SharePointCATHelper initialization."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_resource = MagicMock()
        mock_get_resource.return_value = mock_resource
        mock_site = MagicMock()
        mock_documents = MagicMock()
        mock_site.lists = {"Documents": mock_documents}
        mock_get_site.return_value = mock_site

        helper = SharePointCATHelper(
            mock_context,
            site_name="/teams/test",
            root_folder_name="root",
            sub_folder="subfolder",
        )

        assert helper.site_name == "/teams/test"
        assert helper.root_folder_name == "root"
        assert helper.sub_folder == "subfolder"
        assert helper.sharepoint == mock_resource
        assert helper.site == mock_site
        assert helper.documents == mock_documents
        assert helper.root_folder is None
        assert helper.root_sub_folder is None
        assert helper.category_folders == []

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_sharepoint_resource"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.get_sharepoint_site")
    def test_load_root_folder_success(
        self, mock_get_site: Any, mock_get_resource: Any
    ) -> None:
        """Test successful root folder loading."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_resource = MagicMock()
        mock_get_resource.return_value = mock_resource
        mock_site = MagicMock()
        mock_documents = MagicMock()
        mock_site.lists = {"Documents": mock_documents}
        mock_get_site.return_value = mock_site

        helper = SharePointCATHelper(
            mock_context,
            site_name="/teams/test",
            root_folder_name="root",
            sub_folder="subfolder",
        )

        mock_root_folder = MagicMock()
        mock_root_folder.name = "root"
        mock_documents.drive.root.get_folders().execute_query.return_value = [
            mock_root_folder
        ]

        helper.load_root_folder()

        assert helper.root_folder == mock_root_folder
        mock_context.log.info.assert_called_with(
            "Root folder accessed successfully."
        )

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_sharepoint_resource"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.get_sharepoint_site")
    def test_load_root_folder_not_found(
        self, mock_get_site: Any, mock_get_resource: Any
    ) -> None:
        """Test error when root folder not found."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_resource = MagicMock()
        mock_get_resource.return_value = mock_resource
        mock_site = MagicMock()
        mock_documents = MagicMock()
        mock_site.lists = {"Documents": mock_documents}
        mock_get_site.return_value = mock_site

        helper = SharePointCATHelper(
            mock_context,
            site_name="/teams/test",
            root_folder_name="root",
            sub_folder="subfolder",
        )

        mock_documents.drive.root.get_folders().execute_query.return_value = []

        with pytest.raises(ValueError, match="Root folder 'root' not found."):
            helper.load_root_folder()

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_sharepoint_resource"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.get_sharepoint_site")
    def test_load_sub_folder(
        self, mock_get_site: Any, mock_get_resource: Any
    ) -> None:
        """Test sub folder loading."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_resource = MagicMock()
        mock_get_resource.return_value = mock_resource
        mock_site = MagicMock()
        mock_documents = MagicMock()
        mock_site.lists = {"Documents": mock_documents}
        mock_get_site.return_value = mock_site

        helper = SharePointCATHelper(
            mock_context,
            site_name="/teams/test",
            root_folder_name="root",
            sub_folder="subfolder",
        )

        mock_root_folder = MagicMock()
        mock_root_folder.name = "root"
        mock_documents.drive.root.get_folders().execute_query.return_value = [
            mock_root_folder
        ]

        mock_sub_folder = MagicMock()
        mock_root_folder.get_by_path().get().execute_query.return_value = (
            mock_sub_folder
        )

        helper.load_sub_folder()

        assert helper.root_sub_folder == mock_sub_folder

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_sharepoint_resource"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.get_sharepoint_site")
    def test_list_category_folders(
        self, mock_get_site: Any, mock_get_resource: Any
    ) -> None:
        """Test listing category folders."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_resource = MagicMock()
        mock_get_resource.return_value = mock_resource
        mock_site = MagicMock()
        mock_documents = MagicMock()
        mock_site.lists = {"Documents": mock_documents}
        mock_get_site.return_value = mock_site

        helper = SharePointCATHelper(
            mock_context,
            site_name="/teams/test",
            root_folder_name="root",
            sub_folder="subfolder",
        )

        mock_root_folder = MagicMock()
        mock_root_folder.name = "root"
        mock_documents.drive.root.get_folders().execute_query.return_value = [
            mock_root_folder
        ]

        mock_sub_folder = MagicMock()
        mock_root_folder.get_by_path().get().execute_query.return_value = (
            mock_sub_folder
        )

        mock_cat1 = MagicMock()
        mock_cat1.name = "Category1"
        mock_cat2 = MagicMock()
        mock_cat2.name = "Category2"
        mock_sub_folder.get_folders().execute_query.return_value = [
            mock_cat1,
            mock_cat2,
        ]

        result = helper.list_category_folders()

        assert len(result) == 2
        assert helper.category_folders == [mock_cat1, mock_cat2]


class TestDataClasses:
    """Test cases for dataclass definitions."""

    def test_stage_params_creation(self) -> None:
        """Test StageParams dataclass creation."""
        logger = MagicMock()
        s3_resource = MagicMock()
        connection = MagicMock()
        params = StageParams(
            logger=logger,
            s3_resource=s3_resource,
            connection=connection,
            stage_name="test_stage",
            s3_path="s3://bucket/path",
        )

        assert params.logger == logger
        assert params.s3_resource == s3_resource
        assert params.connection == connection
        assert params.stage_name == "test_stage"
        assert params.s3_path == "s3://bucket/path"

    def test_file_format_params_creation(self) -> None:
        """Test FileFormatParams dataclass creation."""
        context = MagicMock(spec=AssetExecutionContext)
        connection = MagicMock()
        params = FileFormatParams(
            context=context,
            connection=connection,
            parse_format="format1",
            skip_format="format2",
        )

        assert params.context == context
        assert params.connection == connection
        assert params.parse_format == "format1"
        assert params.skip_format == "format2"

    def test_table_params_creation(self) -> None:
        """Test TableParams dataclass creation."""
        context = MagicMock(spec=AssetExecutionContext)
        connection = MagicMock()
        params = TableParams(
            context=context,
            connection=connection,
            category_name="category",
            stage_name="stage",
            parse_format="format1",
            skip_format="format2",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="REPORT",
        )

        assert params.context == context
        assert params.connection == connection
        assert params.category_name == "category"
        assert params.stage_name == "stage"
        assert params.parse_format == "format1"
        assert params.skip_format == "format2"
        assert params.full_s3_path == "s3://bucket/path"
        assert params.date_folder == "2024-01-01"
        assert params.report_name == "REPORT"


class TestGetSharepointResource:
    """Test cases for get_sharepoint_resource function."""

    @patch.dict(
        "os.environ",
        {
            "CAT_REPORT_TENANT_ID": "tenant_id",
            "CAT_REPORT_CLIENT_ID": "client_id",
            "CAT_REPORT_CLIENT_SECRET": "secret",
        },
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.SharePointResource")
    def test_get_sharepoint_resource_success(
        self, mock_sharepoint_class: Any
    ) -> None:
        """Test successful SharePoint resource creation."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_resource = MagicMock()
        mock_sharepoint_class.return_value = mock_resource

        result = get_sharepoint_resource(mock_context)

        assert result == mock_resource
        mock_resource.setup_for_execution.assert_called_once_with(mock_context)
        mock_context.log.info.assert_called_once()


class TestGetSharepointSite:
    """Test cases for get_sharepoint_site function."""

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.constants.SHAREPOINT_BASE_URL",
        "https://test.sharepoint.com/",
    )
    def test_get_sharepoint_site(self) -> None:
        """Test SharePoint site retrieval."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_sharepoint = MagicMock()
        # pylint: disable=protected-access
        mock_client = MagicMock()
        mock_sharepoint._client = mock_client
        mock_site = MagicMock()
        mock_client.sites.get_by_url().get().execute_query.return_value = (
            mock_site
        )

        result = get_sharepoint_site(
            mock_context, mock_sharepoint, "/teams/test"
        )

        assert result == mock_site
        assert mock_context.log.info.call_count == 2


class TestGetCatSharepointHelper:
    """Test cases for get_cat_sharepoint_helper function."""

    @patch("sharkninja.apac_supply_chain.resources.utils.SharePointCATHelper")
    def test_get_cat_sharepoint_helper(self, mock_helper_class: Any) -> None:
        """Test CAT SharePoint helper retrieval."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_helper = MagicMock()
        mock_helper_class.return_value = mock_helper

        result = get_cat_sharepoint_helper(
            mock_context,
            site_name="/teams/test",
            root_folder_name="root",
            sub_folder="subfolder",
        )

        assert result == mock_helper
        mock_helper.load_root_folder.assert_called_once()
        mock_helper.load_sub_folder.assert_called_once()
        mock_helper.list_category_folders.assert_called_once()


class TestSanitizeName:
    """Test cases for sanitize_name function."""

    def test_sanitize_name_with_spaces(self) -> None:
        """Test sanitization of name with spaces."""
        result = sanitize_name("Test Name With Spaces")
        assert result == "Test_Name_With_Spaces"

    def test_sanitize_name_with_special_characters(self) -> None:
        """Test sanitization of name with special characters."""
        result = sanitize_name("Test-Name!@#$%")
        assert result == "Test_Name"

    def test_sanitize_name_with_multiple_underscores(self) -> None:
        """Test sanitization collapses multiple underscores."""
        result = sanitize_name("Test___Name")
        assert result == "Test_Name"

    def test_sanitize_name_with_leading_trailing_underscores(self) -> None:
        """Test sanitization removes leading/trailing underscores."""
        result = sanitize_name("_Test_Name_")
        assert result == "Test_Name"

    def test_sanitize_name_already_clean(self) -> None:
        """Test sanitization of already clean name."""
        result = sanitize_name("TestName123")
        assert result == "TestName123"

    def test_sanitize_name_empty_string(self) -> None:
        """Test sanitization of empty string."""
        result = sanitize_name("")
        assert result == ""

    def test_sanitize_name_only_special_chars(self) -> None:
        """Test sanitization of only special characters."""
        result = sanitize_name("!@#$%")
        assert result == ""


class TestSetDatabaseAndSchema:
    """Test cases for set_database_and_schema function."""

    def test_set_database_and_schema(self) -> None:
        """Test setting database and schema."""
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_logger = MagicMock()

        result = set_database_and_schema(
            mock_connection, mock_logger, "TEST_DB", "TEST_SCHEMA"
        )

        assert result == mock_connection
        assert mock_cursor.execute.call_count == 2
        mock_cursor.execute.assert_any_call("USE DATABASE TEST_DB")
        mock_cursor.execute.assert_any_call("USE SCHEMA TEST_SCHEMA")
        mock_cursor.close.assert_called_once()

    def test_set_database_and_schema_error(self) -> None:
        """Test error handling in set_database_and_schema."""
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.execute.side_effect = Exception("Database error")
        mock_logger = MagicMock()

        with pytest.raises(Exception, match="Database error"):
            set_database_and_schema(
                mock_connection, mock_logger, "TEST_DB", "TEST_SCHEMA"
            )

        mock_cursor.close.assert_called_once()


class TestReplaceExcelExtensionWithCsv:
    """Test cases for replace_excel_extension_with_csv function."""

    def test_replace_xlsx_extension(self) -> None:
        """Test replacement of .xlsx extension."""
        result = replace_excel_extension_with_csv("file.xlsx")
        assert result == "file.csv"

    def test_replace_xlsm_extension(self) -> None:
        """Test replacement of .xlsm extension."""
        result = replace_excel_extension_with_csv("file.xlsm")
        assert result == "file.csv"

    def test_replace_xls_extension(self) -> None:
        """Test replacement of .xls extension."""
        result = replace_excel_extension_with_csv("file.xls")
        assert result == "file.csv"

    def test_replace_with_uppercase(self) -> None:
        """Test replacement with uppercase extension."""
        result = replace_excel_extension_with_csv("file.XLSX")
        assert result == "file.csv"

    def test_replace_with_mixed_case(self) -> None:
        """Test replacement with mixed case extension."""
        result = replace_excel_extension_with_csv("file.XlSx")
        assert result == "file.csv"

    def test_file_without_extension(self) -> None:
        """Test file without extension."""
        result = replace_excel_extension_with_csv("file")
        assert result == "file"

    def test_file_with_csv_extension(self) -> None:
        """Test file that already has csv extension."""
        result = replace_excel_extension_with_csv("file.csv")
        assert result == "file.csv"

    def test_file_with_whitespace(self) -> None:
        """Test file with whitespace."""
        result = replace_excel_extension_with_csv("  file.xlsx  ")
        assert result == "file.csv"


class TestGetLogger:
    """Test cases for get_logger function."""

    def test_get_logger_default_name(self) -> None:
        """Test getting logger with default name."""
        result = get_logger()
        assert isinstance(result, logging.Logger)
        assert result.name == "snowflake_asset"

    def test_get_logger_custom_name(self) -> None:
        """Test getting logger with custom name."""
        result = get_logger("custom_logger")
        assert isinstance(result, logging.Logger)
        assert result.name == "custom_logger"


class TestGetLatestS3FileName:
    """Test cases for get_latest_s3_file_name function."""

    def test_get_latest_s3_file_name_success(self) -> None:
        """Test successful retrieval of latest S3 file."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_s3_resource = MagicMock()
        mock_s3_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_s3_client

        latest_time = datetime.datetime.now()
        older_time = latest_time - datetime.timedelta(hours=1)

        mock_s3_client.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "path/file1.csv", "LastModified": older_time},
                {"Key": "path/file2.csv", "LastModified": latest_time},
            ]
        }

        with patch(
            "sharkninja.apac_supply_chain.resources.utils.BUCKET_NAME",
            "test-bucket",
        ):
            result = get_latest_s3_file_name(
                mock_context, "path", mock_s3_resource
            )

        assert result == "file2.csv"
        mock_s3_client.list_objects_v2.assert_called_once_with(
            Bucket="test-bucket", Prefix="path"
        )

    def test_get_latest_s3_file_name_empty(self) -> None:
        """Test retrieval when no files found."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_s3_resource = MagicMock()
        mock_s3_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_s3_client
        mock_s3_client.list_objects_v2.return_value = {}

        with patch(
            "sharkninja.apac_supply_chain.resources.utils.BUCKET_NAME",
            "test-bucket",
        ):
            result = get_latest_s3_file_name(
                mock_context, "path", mock_s3_resource
            )

        assert result is None

    def test_get_latest_s3_file_name_no_contents(self) -> None:
        """Test retrieval when Contents key is empty list."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_s3_resource = MagicMock()
        mock_s3_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_s3_client
        mock_s3_client.list_objects_v2.return_value = {"Contents": []}

        with patch(
            "sharkninja.apac_supply_chain.resources.utils.BUCKET_NAME",
            "test-bucket",
        ):
            result = get_latest_s3_file_name(
                mock_context, "path", mock_s3_resource
            )

        assert result is None


class TestGetAllS3FileNames:
    """Test cases for get_all_s3_file_names function."""

    def test_get_all_s3_file_names_success(self) -> None:
        """Test successful retrieval of all S3 file names."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_s3_resource = MagicMock()
        mock_s3_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_s3_client

        mock_s3_client.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "path/file1.csv"},
                {"Key": "path/file2.csv"},
                {"Key": "path/file3.txt"},
            ]
        }

        with patch(
            "sharkninja.apac_supply_chain.resources.utils.BUCKET_NAME",
            "test-bucket",
        ):
            result = get_all_s3_file_names(
                mock_context, "path", mock_s3_resource
            )

        assert len(result) == 2
        assert "file1.csv" in result
        assert "file2.csv" in result
        assert "file3.txt" not in result

    def test_get_all_s3_file_names_empty(self) -> None:
        """Test retrieval when no files found."""
        mock_context = MagicMock(spec=AssetExecutionContext)
        mock_context.log = MagicMock()
        mock_s3_resource = MagicMock()
        mock_s3_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_s3_client
        mock_s3_client.list_objects_v2.return_value = {}

        with patch(
            "sharkninja.apac_supply_chain.resources.utils.BUCKET_NAME",
            "test-bucket",
        ):
            result = get_all_s3_file_names(
                mock_context, "path", mock_s3_resource
            )

        assert result == []


class TestBuildTableName:
    """Test cases for build_table_name function."""

    def test_build_table_name_with_action_log_underscore(self) -> None:
        """Test table name building with action_log_ pattern."""
        result = build_table_name("Category", "prefix_action_log_file.xlsx")
        assert result == "CATEGORY_FILE"

    def test_build_table_name_with_action_log_space(self) -> None:
        """Test table name building with 'action log ' pattern."""
        result = build_table_name("My Category", "prefix action log file.xlsx")
        assert result == "MY_CATEGORY_FILE"

    def test_build_table_name_without_action_log(self) -> None:
        """Test table name building without action log."""
        result = build_table_name("My Category", "my_file.xlsx")
        assert result == "MY_CATEGORY_MY_FILE"

    def test_build_table_name_with_special_chars(self) -> None:
        """Test table name building with special characters."""
        result = build_table_name("Cat-1", "file@#$.xlsx")
        assert result == "CAT_1_FILE"


class TestRenameDuplicateColumns:
    """Test cases for rename_duplicate_columns function."""

    def test_rename_duplicate_columns(self) -> None:
        """Test renaming of duplicate columns."""
        data = [[1, 3, 5], [2, 4, 6]]
        df = pd.DataFrame(data, columns=["col", "col", "name"])
        result = rename_duplicate_columns(df)

        assert len(result.columns) == 3
        assert result.columns[0] == "col"
        assert "updated" in result.columns[1]
        assert result.columns[2] == "name"

    def test_rename_no_duplicates(self) -> None:
        """Test with no duplicate columns."""
        df = pd.DataFrame({"col1": [1, 2], "col2": [3, 4]})
        result = rename_duplicate_columns(df)

        assert len(result.columns) == 2
        assert list(result.columns) == ["col1", "col2"]

    def test_rename_triple_duplicates(self) -> None:
        """Test with triple duplicate columns."""
        data = [[1, 2, 3], [4, 5, 6]]
        df = pd.DataFrame(data, columns=["col", "col", "col"])
        result = rename_duplicate_columns(df)

        assert len(result.columns) == 3
        assert result.columns[0] == "col"
        assert "updated" in result.columns[1]
        assert "updated" in result.columns[2]

    def test_rename_with_custom_prefix(self) -> None:
        """Test renaming with custom prefix."""
        data = [[1, 2], [3, 4]]
        df = pd.DataFrame(data, columns=["col", "col"])
        result = rename_duplicate_columns(df, prefix="new_")

        assert len(result.columns) == 2
        assert result.columns[0] == "col"
        assert result.columns[1].startswith("new_")


class TestCleanDataframe:
    """Test cases for clean_dataframe function."""

    def test_clean_dataframe_removes_unnamed_columns(self) -> None:
        """Test that clean_dataframe removes Unnamed columns."""
        df = pd.DataFrame(
            {"col1": [1, 2], "Unnamed: 1": [3, 4], "col2": [5, 6]}
        )
        result = clean_dataframe(df, "test_file.xlsx")

        assert "Unnamed: 1" not in result.columns
        assert "col1" in result.columns
        assert "col2" in result.columns

    def test_clean_dataframe_adds_metadata(self) -> None:
        """Test that clean_dataframe adds metadata columns."""
        df = pd.DataFrame({"col1": [1, 2], "col2": [3, 4]})
        result = clean_dataframe(df, "test_file.xlsx")

        assert "file_name" in result.columns
        assert "created_timestamp" in result.columns
        assert (result["file_name"] == "test_file.xlsx").all()

    def test_clean_dataframe_does_not_add_loaded_at(self) -> None:
        """Test that clean_dataframe does not add a redundant load timestamp."""
        df = pd.DataFrame({"col1": [1, 2]})

        result = clean_dataframe(df, "test_file.xlsx")

        assert "_loaded_at" not in result.columns

    def test_clean_dataframe_cleans_column_names(self) -> None:
        """Test that clean_dataframe cleans column names."""
        df = pd.DataFrame({"Col Name": [1, 2], "Another  Col": [3, 4]})
        result = clean_dataframe(df, "test_file.xlsx")

        assert "col_name" in result.columns
        assert "another_col" in result.columns

    def test_clean_dataframe_handles_duplicate_columns(self) -> None:
        """Test that clean_dataframe handles duplicate columns."""
        data = [[1, 2], [3, 4]]
        df = pd.DataFrame(data, columns=["col", "col"])
        result = clean_dataframe(df, "test_file.xlsx")

        assert len(result.columns) >= 2

    def test_clean_dataframe_strips_underscores(self) -> None:
        """Test that clean_dataframe strips leading/trailing underscores."""
        df = pd.DataFrame({"_col_": [1, 2], "__name__": [3, 4]})
        result = clean_dataframe(df, "test_file.xlsx")

        assert "col" in result.columns
        assert "name" in result.columns


class TestGenerateS3Path:
    """Test cases for generate_s3_path function."""

    def test_generate_s3_path_basic(self) -> None:
        """Test basic S3 path generation."""
        result = generate_s3_path(
            "base/path", "category", "file.xlsx", "2024-01-01"
        )
        assert result == "base/path/category/2024-01-01/file.csv"

    def test_generate_s3_path_with_special_chars(self) -> None:
        """Test S3 path generation with special characters."""
        result = generate_s3_path(
            "base/path", "cat-name", "file@name.xlsx", "2024-01-01"
        )
        expected = "base/path/cat_name/2024-01-01/file_name.csv"
        assert result == expected

    def test_generate_s3_path_with_spaces(self) -> None:
        """Test S3 path generation with spaces."""
        result = generate_s3_path(
            "base/path", "my category", "my file.xlsx", "2024-01-01"
        )
        expected = "base/path/my_category/2024-01-01/my_file.csv"
        assert result == expected


class TestCreateStageInSnowflake:
    """Test cases for create_stage_in_snowflake function."""

    @patch("sharkninja.apac_supply_chain.resources.utils.create_stage")
    def test_create_stage_in_snowflake(self, mock_create_stage: Any) -> None:
        """Test creating stage in Snowflake."""
        logger = MagicMock()
        s3_resource = MagicMock()
        connection = MagicMock()
        params = StageParams(
            logger=logger,
            s3_resource=s3_resource,
            connection=connection,
            stage_name="test_stage",
            s3_path="s3://bucket/path",
        )

        create_stage_in_snowflake(params)

        mock_create_stage.assert_called_once_with(
            logger, s3_resource, connection, "test_stage", "s3://bucket/path"
        )


class TestCreateFileFormats:
    """Test cases for create_file_formats function."""

    @patch("sharkninja.apac_supply_chain.resources.utils.create_file_format")
    def test_create_file_formats(self, mock_create_format: Any) -> None:
        """Test creating file formats."""
        context = MagicMock(spec=AssetExecutionContext)
        connection = MagicMock()
        params = FileFormatParams(
            context=context,
            connection=connection,
            parse_format="format1",
            skip_format="format2",
        )

        create_file_formats(params)

        assert mock_create_format.call_count == 2
        calls = mock_create_format.call_args_list
        # First call for parse format
        assert calls[0] == call(
            context, connection, "format1", parse_header=True, skip_header=None
        )
        # Second call for skip format
        assert calls[1] == call(
            context, connection, "format2", parse_header=False, skip_header=1
        )


class TestCreateTableFromAllFile:
    """Test cases for create_table_from_all_file function."""

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.create_table_using_infer_schema_parse_columns"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.copy_into_table")
    def test_create_table_single_file_cbom(
        self,
        mock_copy: Any,
        mock_create_table: Any,
        mock_get_files: Any,
    ) -> None:
        """Test table creation with single file for CBOM report."""
        mock_get_files.return_value = ["file1.csv"]
        context = MagicMock(spec=AssetExecutionContext)
        connection = MagicMock()
        s3_resource = MagicMock()

        params = TableParams(
            context=context,
            connection=connection,
            category_name="test_category",
            stage_name="test_stage",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="CBOM",
        )

        create_table_from_all_file(params, s3_resource)

        mock_create_table.assert_called_once()
        mock_copy.assert_called_once()

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.create_table_using_infer_schema_parse_columns"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.copy_into_table")
    def test_create_table_multiple_files(
        self,
        mock_copy: Any,
        mock_create_table: Any,
        mock_get_files: Any,
    ) -> None:
        """Test table creation with multiple files."""
        mock_get_files.return_value = ["file1.csv", "file2.csv"]
        context = MagicMock(spec=AssetExecutionContext)
        connection = MagicMock()
        s3_resource = MagicMock()

        params = TableParams(
            context=context,
            connection=connection,
            category_name="test_category",
            stage_name="test_stage",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="OTHER",
        )

        create_table_from_all_file(params, s3_resource)

        assert mock_create_table.call_count == 2
        assert mock_copy.call_count == 2


class TestLogCurrentDbInfo:
    """Test cases for log_current_db_info function."""

    def test_log_current_db_info(self) -> None:
        """Test logging current database info."""
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [
            ["TEST_DB", "TEST_SCHEMA", "ROLE", "WAREHOUSE", "USER"]
        ]
        mock_context = MagicMock(spec=AssetExecutionContext)

        log_current_db_info(mock_connection, mock_context)

        mock_cursor.execute.assert_called_once()
        mock_context.log.info.assert_called_once()


class TestRetryOnTransientErrors:
    """Test cases for retry_on_transient_errors decorator."""

    def test_retry_success_on_first_attempt(self) -> None:
        """Test successful execution on first attempt."""

        @retry_on_transient_errors(max_retries=3, base_delay=1)
        def mock_function() -> str:
            return "success"

        result = mock_function()
        assert result == "success"

    @patch("time.sleep")
    def test_retry_on_http_429_error(self, mock_sleep: Any) -> None:
        """Test retry on HTTP 429 error."""

        @retry_on_transient_errors(max_retries=3, base_delay=1)
        def mock_function_with_429() -> str:
            response = MagicMock()
            response.status_code = 429
            error = requests.exceptions.HTTPError()
            error.response = response
            raise error

        with pytest.raises(RuntimeError, match="Failed after 3 retries"):
            mock_function_with_429()

        # Verify sleep was called for retries (3 retries = 3 sleeps)
        assert mock_sleep.call_count == 3

    @patch("time.sleep")
    def test_retry_on_network_error(self, mock_sleep: Any) -> None:
        """Test retry on network error."""

        @retry_on_transient_errors(max_retries=2, base_delay=1)
        def mock_function_network_error() -> str:
            raise requests.exceptions.RequestException("Network error")

        with pytest.raises(RuntimeError, match="Failed after 2 retries"):
            mock_function_network_error()

        # Verify exponential backoff (2 retries = 2 sleeps)
        assert mock_sleep.call_count == 2

    @patch("time.sleep")
    def test_retry_with_eventual_success(self, mock_sleep: Any) -> None:
        """Test retry that eventually succeeds."""
        call_count = {"count": 0}

        @retry_on_transient_errors(max_retries=5, base_delay=1)
        def mock_function_eventual_success() -> str:
            call_count["count"] += 1
            if call_count["count"] < 3:
                raise requests.exceptions.RequestException("Temporary error")
            return "success"

        result = mock_function_eventual_success()
        assert result == "success"
        assert call_count["count"] == 3
        assert mock_sleep.call_count == 2

    def test_retry_non_transient_http_error(self) -> None:
        """Test that non-transient HTTP errors are not retried."""

        @retry_on_transient_errors(max_retries=3, base_delay=1)
        def mock_function_404() -> str:
            response = MagicMock()
            response.status_code = 404
            error = requests.exceptions.HTTPError()
            error.response = response
            raise error

        with pytest.raises(requests.exceptions.HTTPError):
            mock_function_404()


class TestDownloadSharepointFile:
    """Test cases for download_sharepoint_file function."""

    def test_download_sharepoint_file_success(self) -> None:
        """Test successful file download from SharePoint."""

        mock_file = MagicMock()
        mock_download = MagicMock()
        mock_file.download.return_value = mock_download
        mock_download.execute_query.return_value = None

        result = download_sharepoint_file(mock_file)

        assert result is not None
        mock_file.download.assert_called_once()


class TestCreateStage:
    """Test cases for create_stage function."""

    @patch("sharkninja.apac_supply_chain.resources.utils.Client")
    def test_create_stage_success(self, mock_client_class: Any) -> None:
        """Test successful stage creation."""

        logger = MagicMock()
        s3_resource = MagicMock()
        connection = MagicMock()
        mock_client = MagicMock()
        mock_client_class.return_value = mock_client

        create_stage(
            logger, s3_resource, connection, "test_stage", "s3://bucket/path"
        )

        mock_client_class.assert_called_once()
        mock_client.create_stage.assert_called_once_with(
            s3_resource, "s3://bucket/path", "test_stage"
        )


class TestCreateTableFromAllFileWithColumns:
    """Test cases for create_table_from_all_file_with_columns function."""

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.create_table_with_columns"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.copy_into_table")
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.constants.FPO_DAILY_PROCESS_LATEST_ONLY",
        False,
    )
    def test_create_table_with_columns_all_files(
        self,
        mock_copy: Any,
        mock_create: Any,
        mock_get_files: Any,
    ) -> None:
        """Test table creation with all files."""

        mock_get_files.return_value = ["file1.csv", "file2.csv"]
        context = MagicMock(spec=AssetExecutionContext)
        context.log = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        params = TableParams(
            context=context,
            connection=connection,
            category_name="test_table",
            stage_name="test_stage",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="TEST",
        )

        column_list = ["col1", "col2", "col3"]

        create_table_from_all_file_with_columns(
            params, s3_resource, column_list
        )

        mock_create.assert_called_once()
        assert mock_copy.call_count == 2

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.create_table_with_columns"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.copy_into_table")
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.constants.FPO_DAILY_PROCESS_LATEST_ONLY",
        True,
    )
    def test_create_table_with_columns_latest_only(
        self,
        mock_copy: Any,
        mock_create: Any,
        mock_get_files: Any,
    ) -> None:
        """Test table creation with latest file only."""

        mock_get_files.return_value = [
            "file1.csv",
            "file2.csv",
            "file3.csv",
        ]
        context = MagicMock(spec=AssetExecutionContext)
        context.log = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        params = TableParams(
            context=context,
            connection=connection,
            category_name="test_table",
            stage_name="test_stage",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="TEST",
        )

        column_list = ["col1", "col2"]

        create_table_from_all_file_with_columns(
            params, s3_resource, column_list
        )

        mock_create.assert_called_once()
        # Only one file should be copied (the latest)
        mock_copy.assert_called_once()

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.constants.FPO_DAILY_PROCESS_LATEST_ONLY",
        False,
    )
    def test_create_table_with_columns_no_files(
        self, mock_get_files: Any
    ) -> None:
        """Test table creation with no files found."""

        mock_get_files.return_value = []
        context = MagicMock(spec=AssetExecutionContext)
        context.log = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        params = TableParams(
            context=context,
            connection=connection,
            category_name="test_table",
            stage_name="test_stage",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="TEST",
        )

        column_list = ["col1"]

        # Should not raise error, just log warning
        create_table_from_all_file_with_columns(
            params, s3_resource, column_list
        )

        context.log.warning.assert_called()

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.constants.FPO_DAILY_PROCESS_LATEST_ONLY",
        True,
    )
    def test_create_table_with_columns_empty_after_filter(
        self, mock_get_files: Any
    ) -> None:
        """Test table creation when no files remain after filtering."""

        mock_get_files.return_value = []
        context = MagicMock(spec=AssetExecutionContext)
        context.log = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        params = TableParams(
            context=context,
            connection=connection,
            category_name="test_table",
            stage_name="test_stage",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="TEST",
        )

        column_list = ["col1"]

        create_table_from_all_file_with_columns(
            params, s3_resource, column_list
        )

        # Should warn about no files
        context.log.warning.assert_called()


class TestSanitizeNameExtensions:
    """Extended test cases for sanitize_name with file extensions."""

    def test_sanitize_name_with_csv_extension(self) -> None:
        """Test sanitization preserves CSV extension."""
        result = sanitize_name("Test File Name.csv")
        assert result == "Test_File_Name.csv"

    def test_sanitize_name_with_xlsx_extension(self) -> None:
        """Test sanitization preserves XLSX extension."""
        result = sanitize_name("Report (Final).xlsx")
        assert result == "Report_Final.xlsx"

    def test_sanitize_name_with_multiple_dots(self) -> None:
        """Test sanitization with multiple dots in filename."""
        result = sanitize_name("file.name.with.dots.txt")
        # Only the last extension should be preserved
        assert result.endswith(".txt")


class TestCreateTableFromAllFileEdgeCases:
    """Edge case tests for create_table_from_all_file."""

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.create_table_using_infer_schema_parse_columns"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.copy_into_table")
    def test_create_table_supplier_mapping_report(
        self,
        mock_copy: Any,  # pylint: disable=unused-argument
        mock_create_table: Any,
        mock_get_files: Any,
    ) -> None:
        """Test table creation for SUPPLIER_MAPPING report."""
        mock_get_files.return_value = ["mapping.csv"]
        context = MagicMock(spec=AssetExecutionContext)
        context.log = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        params = TableParams(
            context=context,
            connection=connection,
            category_name="supplier_mapping",
            stage_name="test_stage",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="SUPPLIER_MAPPING",
        )

        create_table_from_all_file(params, s3_resource)

        # Single file report should use category_name as table name
        mock_create_table.assert_called_once()
        assert "supplier_mapping" in str(mock_create_table.call_args)

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.create_table_using_infer_schema_parse_columns"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.copy_into_table")
    def test_create_table_fpo_history_report(
        self,
        mock_copy: Any,
        mock_create_table: Any,
        mock_get_files: Any,
    ) -> None:
        """Test table creation for FPO_HISTORY report."""
        mock_get_files.return_value = ["history.csv"]
        context = MagicMock(spec=AssetExecutionContext)
        context.log = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        params = TableParams(
            context=context,
            connection=connection,
            category_name="fpo_history",
            stage_name="test_stage",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="FPO_HISTORY",
        )

        create_table_from_all_file(params, s3_resource)

        mock_create_table.assert_called_once()
        mock_copy.assert_called_once()

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.create_table_using_infer_schema_parse_columns"
    )
    @patch("sharkninja.apac_supply_chain.resources.utils.copy_into_table")
    def test_create_table_project_tracker_report(
        self,
        mock_copy: Any,
        mock_create_table: Any,
        mock_get_files: Any,
    ) -> None:
        """Test table creation for PROJECT_TRACKER report."""
        mock_get_files.return_value = ["tracker.csv"]
        context = MagicMock(spec=AssetExecutionContext)
        context.log = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()

        params = TableParams(
            context=context,
            connection=connection,
            category_name="project_tracker",
            stage_name="test_stage",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            full_s3_path="s3://bucket/path",
            date_folder="2024-01-01",
            report_name="PROJECT_TRACKER",
        )

        create_table_from_all_file(params, s3_resource)

        mock_create_table.assert_called_once()
        mock_copy.assert_called_once()


# ──────────────────────────────────────────────────────────────────────────────
# New test classes for previously uncovered functions
# ──────────────────────────────────────────────────────────────────────────────


class TestSnowflakeTableExists:
    """Test _snowflake_table_exists helper."""

    def test_returns_true_when_table_exists(self) -> None:
        """Returns True when Snowflake reports count > 0."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchone.return_value = (1,)

        assert _snowflake_table_exists(mock_conn, "MY_TABLE") is True
        mock_cursor.close.assert_called_once()

    def test_returns_false_when_table_absent(self) -> None:
        """Returns False when Snowflake reports count == 0."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchone.return_value = (0,)

        assert _snowflake_table_exists(mock_conn, "MY_TABLE") is False


class TestCreateSingleTableFromDateFolder:
    """Test create_single_table_from_date_folder."""

    def _make_params(self) -> TableParams:
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        return TableParams(
            context=ctx,
            connection=MagicMock(),
            stage_name="my_stage",
            category_name="REPORT",
            full_s3_path="prefix/2025-01-01",
            date_folder="2025-01-01",
            parse_format="parse_fmt",
            skip_format="skip_fmt",
            report_name="REPORT",
        )

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    def test_no_files_returns_zero(self, mock_files: Any) -> None:
        """Returns zero counts when no files found."""
        mock_files.return_value = []
        params = self._make_params()
        result = create_single_table_from_date_folder(params, MagicMock())
        assert result == {"files_found": 0, "files_loaded": 0}

    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_latest_s3_file_name"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    def test_no_latest_file_returns_files_found_zero_loaded(
        self, mock_files: Any, mock_latest: Any
    ) -> None:
        """Returns files_found but 0 loaded when latest file can't be determined."""
        mock_files.return_value = ["file1.csv", "file2.csv"]
        mock_latest.return_value = None
        params = self._make_params()
        result = create_single_table_from_date_folder(params, MagicMock())
        assert result == {"files_found": 2, "files_loaded": 0}

    @patch("sharkninja.apac_supply_chain.resources.utils.copy_into_table")
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.create_table_using_infer_schema_parse_columns"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_latest_s3_file_name"
    )
    @patch(
        "sharkninja.apac_supply_chain.resources.utils.get_all_s3_file_names"
    )
    def test_success_loads_all_files(
        self,
        mock_files: Any,
        mock_latest: Any,
        mock_create: Any,
        mock_copy: Any,
    ) -> None:
        """All found files are loaded into Snowflake."""
        mock_files.return_value = ["a.csv", "b.csv"]
        mock_latest.return_value = "a.csv"
        params = self._make_params()
        result = create_single_table_from_date_folder(params, MagicMock())
        assert result == {"files_found": 2, "files_loaded": 2}
        mock_create.assert_called_once()
        assert mock_copy.call_count == 2


class TestGenerateS3FlatPath:
    """Test generate_s3_flat_path."""

    def test_csv_file(self) -> None:
        """Spaces in filename are replaced with underscores."""
        path = generate_s3_flat_path("base", "My File.csv", "2025-01")
        assert path == "base/2025-01/My_File.csv"

    def test_excel_extension_converted(self) -> None:
        """Excel file extension is converted to .csv in the output path."""
        path = generate_s3_flat_path("root", "data.xlsx", "2025-02")
        assert path.endswith(".csv")
        assert "2025-02" in path


class TestParseFileToDataframe:
    """Test parse_file_to_dataframe."""

    def test_csv_file(self, tmp_path) -> None:
        """CSV file is parsed into a DataFrame with correct columns and rows."""
        csv_file = tmp_path / "data.csv"
        csv_file.write_text("col1,col2\nval1,val2")
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        df = parse_file_to_dataframe(str(csv_file), "data.csv", ctx)
        assert list(df.columns) == ["col1", "col2"]
        assert len(df) == 1

    def test_unsupported_type_returns_empty(self, tmp_path) -> None:
        """Unsupported file type returns an empty DataFrame."""
        f = tmp_path / "data.json"
        f.write_text("{}")
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        df = parse_file_to_dataframe(str(f), "data.json", ctx)
        assert df.empty

    def test_parse_error_returns_empty(self, tmp_path) -> None:
        """Corrupt file triggers exception → empty DataFrame."""
        f = tmp_path / "bad.csv"
        f.write_bytes(b"\x00\xff\xfe")
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        with patch(
            "sharkninja.apac_supply_chain.resources.utils.pd.read_csv",
            side_effect=ValueError("bad"),
        ):
            df = parse_file_to_dataframe(str(f), "bad.csv", ctx)
        assert df.empty


class TestParseBytesToDataframe:
    """Test parse_bytes_to_dataframe."""

    def test_csv_bytes(self) -> None:
        """CSV bytes are parsed into a DataFrame with correct columns."""
        data = b"col1,col2\nval1,val2"
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        df = parse_bytes_to_dataframe(data, "data.csv", ctx)
        assert list(df.columns) == ["col1", "col2"]

    def test_csv_bytes_support_bad_line_handling(self) -> None:
        """Configured bad-line handling skips malformed CSV rows."""
        data = b"col1,col2\nval1,val2\nbad,row,extra\nval3,val4\n"
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()

        df = parse_bytes_to_dataframe(
            data,
            "data.csv",
            ctx,
            csv_read_kwargs={"on_bad_lines": "warn"},
        )

        assert df.to_dict("records") == [
            {"col1": "val1", "col2": "val2"},
            {"col1": "val3", "col2": "val4"},
        ]

    def test_excel_bytes_skip_configured_leading_rows(self) -> None:
        """Excel parsing starts at the configured header row."""
        workbook = io.BytesIO()
        pd.DataFrame(
            [
                ["Report title", None],
                ["Generated metadata", None],
                ["Additional metadata", None],
                ["", ""],
                ["Item Number", "Description"],
                ["A-100", "Tool"],
            ]
        ).to_excel(
            workbook,
            index=False,
            header=False,
            engine="openpyxl",
        )
        context = MagicMock(spec=AssetExecutionContext)
        context.log = MagicMock()

        df = parse_bytes_to_dataframe(
            workbook.getvalue(),
            "tooling.xlsx",
            context,
            excel_read_kwargs={"skiprows": 4},
        )

        assert list(df.columns) == ["Item Number", "Description"]
        assert df.to_dict("records") == [
            {"Item Number": "A-100", "Description": "Tool"}
        ]

    def test_unsupported_bytes_returns_empty(self) -> None:
        """Unsupported file extension in name returns an empty DataFrame."""
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        df = parse_bytes_to_dataframe(b"garbage", "data.json", ctx)
        assert df.empty


class TestUnpivotDateColumns:
    """Test unpivot_date_columns."""

    def test_date_columns_are_melted(self) -> None:
        """Date-formatted columns are melted into attribute/value pairs."""
        df = pd.DataFrame(
            {"Product": ["A"], "03_29_26": [100], "04_01_26": [200]}
        )
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        result = unpivot_date_columns(df, ctx, "test.csv")
        assert "attribute" in result.columns
        assert "value" in result.columns
        assert "Product" in result.columns
        assert len(result) == 2

    def test_no_date_columns_returns_unchanged(self) -> None:
        """DataFrame without date columns is returned unchanged."""
        df = pd.DataFrame({"Product": ["A", "B"], "Revenue": [1, 2]})
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        result = unpivot_date_columns(df, ctx, "test.csv")
        assert list(result.columns) == ["Product", "Revenue"]


class TestGetProcessedCsvFilesFromS3:
    """Test get_processed_csv_files_from_s3."""

    def test_returns_valid_csv_filenames(self) -> None:
        """Only CSV filenames without spaces are returned from S3."""
        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client
        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "prefix/2025-01/report.csv"},
                    {"Key": "prefix/2025-01/bad file.csv"},  # space → skip
                    {"Key": "prefix/2025-01/data.txt"},  # not csv → skip
                ]
            }
        ]
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()

        result = get_processed_csv_files_from_s3(
            mock_s3, ctx, "prefix/2025-01"
        )
        assert "report.csv" in result
        assert "bad file.csv" not in result
        assert "data.txt" not in result

    def test_exception_returns_empty_set(self) -> None:
        """S3 paginator exception returns an empty set."""
        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client
        mock_client.get_paginator.side_effect = OSError("AWS down")
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()

        result = get_processed_csv_files_from_s3(mock_s3, ctx, "prefix")
        assert result == set()


class TestGetS3CsvFilesWithTimestamps:
    """Test get_s3_csv_files_with_timestamps."""

    def test_returns_valid_files_with_timestamps(self) -> None:
        """Returns list of (path, timestamp) tuples for valid CSV filenames."""
        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client
        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator

        ts = datetime.datetime(2025, 1, 1, 12, 0, 0)
        mock_paginator.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "base/2025-01/report.csv", "LastModified": ts},
                    {
                        "Key": "base/2025-01/bad+file.csv",
                        "LastModified": ts,
                    },  # + → skip
                    {
                        "Key": "base/2025-01/notes.txt",
                        "LastModified": ts,
                    },  # not csv → skip
                ]
            }
        ]

        result = get_s3_csv_files_with_timestamps(mock_s3, "base/2025-01")
        assert len(result) == 1
        path, modified = result[0]
        assert "report.csv" in path
        assert modified == ts

    def test_empty_bucket_returns_empty_list(self) -> None:
        """S3 prefix with no Contents key returns an empty list."""
        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client
        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [{}]  # no Contents key

        result = get_s3_csv_files_with_timestamps(mock_s3, "base/empty")
        assert not result


class TestParseZipToDataframe:
    """Test parse_zip_to_dataframe."""

    def test_zip_with_excel_member_uses_excel_read_kwargs(
        self, tmp_path: Path
    ) -> None:
        """Excel parsing options are applied to workbook members in a ZIP."""
        workbook = io.BytesIO()
        pd.DataFrame(
            [
                ["Report title", None],
                ["Generated metadata", None],
                ["Additional metadata", None],
                ["", ""],
                ["Item Number", "Description"],
                ["A-100", "Tool"],
            ]
        ).to_excel(
            workbook,
            index=False,
            header=False,
            engine="openpyxl",
        )
        zip_path = tmp_path / "tooling.zip"
        with zipfile.ZipFile(zip_path, "w") as archive:
            archive.writestr("tooling.xlsx", workbook.getvalue())

        context = MagicMock(spec=AssetExecutionContext)
        context.log = MagicMock()
        df = parse_zip_to_dataframe(
            str(zip_path),
            "tooling.zip",
            context,
            excel_read_kwargs={"skiprows": 4},
        )

        assert list(df.columns) == ["Item Number", "Description"]
        assert df.to_dict("records") == [
            {"Item Number": "A-100", "Description": "Tool"}
        ]

    def test_zip_with_csv_member(self, tmp_path) -> None:
        """ZIP containing a CSV member is parsed into a non-empty DataFrame."""
        csv_content = b"col1,col2\nval1,val2"
        zip_path = tmp_path / "archive.zip"
        with zipfile.ZipFile(str(zip_path), "w") as zf:
            zf.writestr("data.csv", csv_content)

        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        df = parse_zip_to_dataframe(str(zip_path), "archive.zip", ctx)
        assert not df.empty
        assert "col1" in df.columns

    def test_zip_with_tab_delimited_text_member(self, tmp_path) -> None:
        """ZIP containing delimited text is parsed with the given CSV options."""
        zip_path = tmp_path / "archive.zip"
        with zipfile.ZipFile(str(zip_path), "w") as zf:
            zf.writestr("data.txt", "col1\tcol2\nval1\tval2")

        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        df = parse_zip_to_dataframe(
            str(zip_path),
            "archive.zip",
            ctx,
            csv_read_kwargs={"sep": None, "engine": "python"},
        )

        assert df.to_dict(orient="records") == [
            {"col1": "val1", "col2": "val2"}
        ]

    def test_zip_parses_only_selected_members(self, tmp_path) -> None:
        """A member filter excludes other supported files from the result."""
        zip_path = tmp_path / "archive.zip"
        with zipfile.ZipFile(str(zip_path), "w") as zf:
            zf.writestr("selected.txt", "col1\nselected")
            zf.writestr("other.csv", "col1\nother")

        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        df = parse_zip_to_dataframe(
            str(zip_path),
            "archive.zip",
            ctx,
            member_names={"selected.txt"},
        )

        assert df.to_dict(orient="records") == [{"col1": "selected"}]

    def test_zip_with_unsupported_member_returns_empty(self, tmp_path) -> None:
        """ZIP containing only non-CSV members returns an empty DataFrame."""
        zip_path = tmp_path / "archive.zip"
        with zipfile.ZipFile(str(zip_path), "w") as zf:
            zf.writestr("readme.json", "nothing here")

        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        df = parse_zip_to_dataframe(str(zip_path), "archive.zip", ctx)
        assert df.empty

    def test_corrupt_zip_returns_empty(self, tmp_path) -> None:
        """Corrupt ZIP file returns an empty DataFrame."""
        bad_zip = tmp_path / "bad.zip"
        bad_zip.write_bytes(b"not a zip")
        ctx = MagicMock(spec=AssetExecutionContext)
        ctx.log = MagicMock()
        df = parse_zip_to_dataframe(str(bad_zip), "bad.zip", ctx)
        assert df.empty


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
