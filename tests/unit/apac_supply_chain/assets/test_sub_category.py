# pylint: disable=protected-access, line-too-long, too-many-arguments
"""Comprehensive unit tests for sub_category module with 85%+ coverage."""

import io
from pathlib import PurePosixPath
from typing import Any
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from snowflake.connector.errors import DatabaseError

import sharkninja.apac_supply_chain.assets.sub_category as sub_cat
from dagster import AssetExecutionContext, build_asset_context


class TestSubCategoryFileDef:
    """Test suite for SubCategoryFileDef class."""

    def test_init_sets_path_and_extension_sub_cat(self) -> None:
        """Test that __init__ sets path and extension correctly."""
        path_sub_cat = PurePosixPath("test/path/sub_cat")
        file_def_sub_cat = sub_cat.SubCategoryFileDef(path_sub_cat)

        assert file_def_sub_cat.path == path_sub_cat
        assert file_def_sub_cat.extension == "csv"

    def test_s3_path_sub_category_sub_cat(self, capsys: Any) -> None:
        """Test s3_path_sub_category method."""
        path_sub_cat = PurePosixPath("test/path/sub_cat")
        file_def_sub_cat = sub_cat.SubCategoryFileDef(path_sub_cat)
        file_def_sub_cat.s3_path_sub_category()

        captured_sub_cat = capsys.readouterr()
        assert "This is S3 Path for Sub Category" in captured_sub_cat.out


class TestGetCurrentDateFolderSubCat:
    """Test suite for get_current_date_folder_sub_cat function."""

    def test_returns_today_sub_cat(self) -> None:
        """Test that function returns string in correct format."""
        result_sub_cat = sub_cat.get_current_date_folder_sub_cat()

        assert isinstance(result_sub_cat, str)
        assert len(result_sub_cat) == 10
        assert result_sub_cat.count("-") == 2


class TestGetSharepointSubFolderSubCat:
    """Test suite for _get_sharepoint_sub_folder_sub_cat function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.get_sharepoint_resource"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.get_sharepoint_site"
    )
    def test_get_sharepoint_sub_folder_sub_cat_root_not_found(
        self,
        mock_get_site_sub_cat: Any,
        mock_get_resource_sub_cat: Any,  # pylint: disable=unused-argument
    ) -> None:
        """Test error when root folder not found."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()

        mock_sharepoint_sub_cat = MagicMock()
        mock_get_resource_sub_cat.return_value = mock_sharepoint_sub_cat

        mock_site_sub_cat = MagicMock()
        mock_get_site_sub_cat.return_value = mock_site_sub_cat

        mock_documents_sub_cat = MagicMock()
        mock_site_sub_cat.lists = {"Documents": mock_documents_sub_cat}

        mock_documents_sub_cat.drive.root.get_folders().execute_query.return_value = (
            []
        )

        with pytest.raises(ValueError):
            sub_cat._get_sharepoint_sub_folder_sub_cat(mock_context_sub_cat)

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.get_sharepoint_resource"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.get_sharepoint_site"
    )
    def test_get_sharepoint_sub_folder_sub_cat_runtime_error(
        self,
        mock_get_site_sub_cat: Any,
        mock_get_resource_sub_cat: Any,  # pylint: disable=unused-argument
    ) -> None:
        """Test RuntimeError handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()

        mock_get_resource_sub_cat.side_effect = RuntimeError(
            "Connection failed"
        )
        mock_site_sub_cat = MagicMock()
        mock_get_site_sub_cat.return_value = mock_site_sub_cat

        with pytest.raises(RuntimeError):
            sub_cat._get_sharepoint_sub_folder_sub_cat(mock_context_sub_cat)


class TestGetFilesFromSubFolderSubCat:
    """Test suite for _get_files_from_sub_folder_sub_cat function."""

    def test_get_files_from_sub_folder_sub_cat_success(self) -> None:
        """Test successful file retrieval."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_sub_folder_sub_cat = MagicMock()

        mock_file1_sub_cat = MagicMock()
        mock_file1_sub_cat.name = "file1_sub_cat.xlsx"
        mock_file2_sub_cat = MagicMock()
        mock_file2_sub_cat.name = "file2_sub_cat.xlsx"

        mock_sub_folder_sub_cat.get_files().execute_query.return_value = [
            mock_file1_sub_cat,
            mock_file2_sub_cat,
        ]

        result_sub_cat = sub_cat._get_files_from_sub_folder_sub_cat(
            mock_context_sub_cat, mock_sub_folder_sub_cat
        )

        assert len(result_sub_cat) == 2
        assert result_sub_cat[0] == mock_file1_sub_cat
        assert result_sub_cat[1] == mock_file2_sub_cat

    def test_get_files_from_sub_folder_sub_cat_runtime_error(self) -> None:
        """Test RuntimeError handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_sub_folder_sub_cat = MagicMock()

        mock_sub_folder_sub_cat.get_files().execute_query.side_effect = (
            RuntimeError("Query failed")
        )

        with pytest.raises(RuntimeError):
            sub_cat._get_files_from_sub_folder_sub_cat(
                mock_context_sub_cat, mock_sub_folder_sub_cat
            )


class TestFilterFilesByPrefixSubCat:
    """Test suite for _filter_files_by_prefix_sub_cat function."""

    def test_filter_files_by_prefix_sub_cat_matches(self) -> None:
        """Test filtering files that match prefix."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()

        mock_file1_sub_cat = MagicMock()
        mock_file1_sub_cat.name = (
            f"{sub_cat.SUB_CAT_FILE_NAME_PREFIX}file1.xlsx"
        )
        mock_file2_sub_cat = MagicMock()
        mock_file2_sub_cat.name = "other_file.xlsx"
        mock_file3_sub_cat = MagicMock()
        mock_file3_sub_cat.name = (
            f"{sub_cat.SUB_CAT_FILE_NAME_PREFIX}file2.xlsx"
        )

        files_sub_cat = [
            mock_file1_sub_cat,
            mock_file2_sub_cat,
            mock_file3_sub_cat,
        ]

        filtered_sub_cat, skipped_sub_cat = (
            sub_cat._filter_files_by_prefix_sub_cat(
                files_sub_cat, mock_context_sub_cat
            )
        )

        assert len(filtered_sub_cat) == 2
        assert skipped_sub_cat == 1
        assert mock_file1_sub_cat in filtered_sub_cat
        assert mock_file3_sub_cat in filtered_sub_cat

    def test_filter_files_by_prefix_sub_cat_no_matches(self) -> None:
        """Test filtering when no files match prefix."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()

        mock_file1_sub_cat = MagicMock()
        mock_file1_sub_cat.name = "file1_sub_cat.xlsx"
        mock_file2_sub_cat = MagicMock()
        mock_file2_sub_cat.name = "file2_sub_cat.xlsx"

        files_sub_cat = [mock_file1_sub_cat, mock_file2_sub_cat]

        filtered_sub_cat, skipped_sub_cat = (
            sub_cat._filter_files_by_prefix_sub_cat(
                files_sub_cat, mock_context_sub_cat
            )
        )

        assert len(filtered_sub_cat) == 0
        assert skipped_sub_cat == 2


class TestValidateFileExtensionSubCat:
    """Test suite for _validate_file_extension_sub_cat function."""

    def test_validate_file_extension_sub_cat_valid_xlsx(self) -> None:
        """Test validation with valid .xlsx extension."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "file_sub_cat.xlsx"

        result_sub_cat = sub_cat._validate_file_extension_sub_cat(
            mock_file_sub_cat, mock_context_sub_cat
        )

        assert result_sub_cat is True

    def test_validate_file_extension_sub_cat_valid_xls(self) -> None:
        """Test validation with valid .xls extension."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "file_sub_cat.xls"

        result_sub_cat = sub_cat._validate_file_extension_sub_cat(
            mock_file_sub_cat, mock_context_sub_cat
        )

        assert result_sub_cat is True

    def test_validate_file_extension_sub_cat_valid_xlsm(self) -> None:
        """Test validation with valid .xlsm extension."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "file_sub_cat.xlsm"

        result_sub_cat = sub_cat._validate_file_extension_sub_cat(
            mock_file_sub_cat, mock_context_sub_cat
        )

        assert result_sub_cat is True

    def test_validate_file_extension_sub_cat_invalid(self) -> None:
        """Test validation with invalid extension."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "file_sub_cat.txt"

        result_sub_cat = sub_cat._validate_file_extension_sub_cat(
            mock_file_sub_cat, mock_context_sub_cat
        )

        assert result_sub_cat is False


class TestDownloadAndParseExcelSubCat:
    """Test suite for _download_and_parse_excel_sub_cat function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.download_sharepoint_file"
    )
    @patch("sharkninja.apac_supply_chain.assets.sub_category.pd.ExcelFile")
    @patch("sharkninja.apac_supply_chain.assets.sub_category.pd.read_excel")
    def test_download_and_parse_excel_sub_cat_success(
        self,
        mock_read_excel_sub_cat: Any,
        mock_excel_file_sub_cat: Any,
        mock_download_sub_cat: Any,
    ) -> None:
        """Test successful download and parse."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "test_sub_cat.xlsx"

        mock_file_stream_sub_cat = io.BytesIO()
        mock_download_sub_cat.return_value = mock_file_stream_sub_cat

        mock_xls_sub_cat = MagicMock()
        mock_xls_sub_cat.sheet_names = [sub_cat.SUB_CAT_SHEET_NAME]
        mock_excel_file_sub_cat.return_value = mock_xls_sub_cat

        test_df_sub_cat = pd.DataFrame({"col1": [1, 2], "col2": [3, 4]})
        mock_read_excel_sub_cat.return_value = test_df_sub_cat

        success_sub_cat, df_sub_cat, count_sub_cat = (
            sub_cat._download_and_parse_excel_sub_cat(
                mock_file_sub_cat, mock_context_sub_cat
            )
        )

        assert success_sub_cat is True
        assert isinstance(df_sub_cat, pd.DataFrame)
        assert count_sub_cat == 2

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.download_sharepoint_file"
    )
    @patch("sharkninja.apac_supply_chain.assets.sub_category.pd.ExcelFile")
    def test_download_and_parse_excel_sub_cat_sheet_not_found(
        self, mock_excel_file_sub_cat: Any, mock_download_sub_cat: Any
    ) -> None:
        """Test when sheet name not found."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "test_sub_cat.xlsx"

        mock_file_stream_sub_cat = io.BytesIO()
        mock_download_sub_cat.return_value = mock_file_stream_sub_cat

        mock_xls_sub_cat = MagicMock()
        mock_xls_sub_cat.sheet_names = ["OtherSheet"]
        mock_excel_file_sub_cat.return_value = mock_xls_sub_cat

        success_sub_cat, df_sub_cat, count_sub_cat = (
            sub_cat._download_and_parse_excel_sub_cat(
                mock_file_sub_cat, mock_context_sub_cat
            )
        )

        assert success_sub_cat is False
        assert df_sub_cat is None
        assert count_sub_cat == 0

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.download_sharepoint_file"
    )
    def test_download_and_parse_excel_sub_cat_file_not_found_error(
        self, mock_download_sub_cat: Any
    ) -> None:
        """Test FileNotFoundError handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "test_sub_cat.xlsx"

        mock_download_sub_cat.side_effect = FileNotFoundError("File not found")

        success_sub_cat, df_sub_cat, count_sub_cat = (
            sub_cat._download_and_parse_excel_sub_cat(
                mock_file_sub_cat, mock_context_sub_cat
            )
        )

        assert success_sub_cat is False
        assert df_sub_cat is None
        assert count_sub_cat == 0

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.download_sharepoint_file"
    )
    def test_download_and_parse_excel_sub_cat_runtime_error(
        self, mock_download_sub_cat: Any
    ) -> None:
        """Test RuntimeError handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "test_sub_cat.xlsx"

        mock_download_sub_cat.side_effect = RuntimeError("Download failed")

        success_sub_cat, df_sub_cat, count_sub_cat = (
            sub_cat._download_and_parse_excel_sub_cat(
                mock_file_sub_cat, mock_context_sub_cat
            )
        )

        assert success_sub_cat is False
        assert df_sub_cat is None
        assert count_sub_cat == 0


class TestReorderColumnsWithMetadataLastSubCat:
    """Test suite for _reorder_columns_with_metadata_last_sub_cat function."""

    def test_reorder_columns_with_metadata_last_sub_cat(self) -> None:
        """Test column reordering."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()

        df_sub_cat = pd.DataFrame(
            {
                "col1": [1, 2],
                "file_name": ["f1", "f2"],
                "col2": [3, 4],
                "created_timestamp": ["t1", "t2"],
            }
        )

        result_sub_cat = sub_cat._reorder_columns_with_metadata_last_sub_cat(
            df_sub_cat, mock_context_sub_cat
        )

        # Last two columns should be metadata
        assert result_sub_cat.columns[-2] == "file_name"
        assert result_sub_cat.columns[-1] == "created_timestamp"
        # First two should be original columns
        assert result_sub_cat.columns[0] in ["col1", "col2"]
        assert result_sub_cat.columns[1] in ["col1", "col2"]

    def test_reorder_columns_with_metadata_last_sub_cat_error(self) -> None:
        """Test error handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()

        # Create invalid dataframe that will cause error
        with pytest.raises(Exception):
            sub_cat._reorder_columns_with_metadata_last_sub_cat(
                None, mock_context_sub_cat
            )


class TestConvertToCsvBytesSubCat:
    """Test suite for _convert_to_csv_bytes_sub_cat function."""

    def test_convert_to_csv_bytes_sub_cat(self) -> None:
        """Test DataFrame to CSV bytes conversion."""
        df_sub_cat = pd.DataFrame({"col1": [1, 2], "col2": [3, 4]})

        result_sub_cat = sub_cat._convert_to_csv_bytes_sub_cat(df_sub_cat)

        assert isinstance(result_sub_cat, io.BytesIO)
        content_sub_cat = result_sub_cat.getvalue().decode()
        assert "col1" in content_sub_cat
        assert "col2" in content_sub_cat


class TestUploadFileToS3SubCat:
    """Test suite for _upload_file_to_s3_sub_cat function."""

    @patch("sharkninja.apac_supply_chain.assets.sub_category.upload_to_s3")
    def test_upload_file_to_s3_sub_cat_success(
        self, mock_upload_sub_cat: Any
    ) -> None:
        """Test successful S3 upload."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_s3_resource_sub_cat = MagicMock()
        csv_bytes_sub_cat = io.BytesIO(b"test_sub_cat")

        result_sub_cat = sub_cat._upload_file_to_s3_sub_cat(
            mock_s3_resource_sub_cat,
            "path/file_sub_cat.csv",
            csv_bytes_sub_cat,
            "file_sub_cat.xlsx",
            mock_context_sub_cat,
        )

        assert result_sub_cat is True
        mock_upload_sub_cat.assert_called_once()

    @patch("sharkninja.apac_supply_chain.assets.sub_category.upload_to_s3")
    def test_upload_file_to_s3_sub_cat_failure(
        self, mock_upload_sub_cat: Any
    ) -> None:
        """Test S3 upload failure."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_s3_resource_sub_cat = MagicMock()
        csv_bytes_sub_cat = io.BytesIO(b"test_sub_cat")

        mock_upload_sub_cat.side_effect = RuntimeError("Upload failed")

        result_sub_cat = sub_cat._upload_file_to_s3_sub_cat(
            mock_s3_resource_sub_cat,
            "path/file_sub_cat.csv",
            csv_bytes_sub_cat,
            "file_sub_cat.xlsx",
            mock_context_sub_cat,
        )

        assert result_sub_cat is False


class TestProcessSingleFileSubCat:
    """Test suite for _process_single_file_sub_cat function."""

    def test_process_single_file_sub_cat_success(self, mocker: Any) -> None:
        """Test successful file processing."""
        mock_validate_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category._validate_file_extension_sub_cat"
        )
        mock_download_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category._download_and_parse_excel_sub_cat"
        )
        mock_clean_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category.clean_dataframe"
        )
        mock_reorder_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category._reorder_columns_with_metadata_last_sub_cat"
        )
        mock_generate_path_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category.generate_s3_path"
        )
        mock_convert_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category._convert_to_csv_bytes_sub_cat"
        )
        mock_upload_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category._upload_file_to_s3_sub_cat"
        )

        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "test_sub_cat.xlsx"
        mock_s3_resource_sub_cat = MagicMock()

        mock_validate_sub_cat.return_value = True
        test_df_sub_cat = pd.DataFrame({"col1": [1, 2]})
        mock_download_sub_cat.return_value = (True, test_df_sub_cat, 2)
        mock_clean_sub_cat.return_value = test_df_sub_cat
        mock_reorder_sub_cat.return_value = test_df_sub_cat
        mock_generate_path_sub_cat.return_value = "s3/path/sub_cat"
        mock_convert_sub_cat.return_value = io.BytesIO(b"data_sub_cat")
        mock_upload_sub_cat.return_value = True

        result_sub_cat = sub_cat._process_single_file_sub_cat(
            mock_file_sub_cat,
            mock_s3_resource_sub_cat,
            "2024-01-01",
            mock_context_sub_cat,
        )

        assert result_sub_cat is True

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._validate_file_extension_sub_cat"
    )
    def test_process_single_file_sub_cat_invalid_extension(
        self, mock_validate_sub_cat: Any
    ) -> None:
        """Test processing with invalid extension."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_file_sub_cat = MagicMock()
        mock_s3_resource_sub_cat = MagicMock()

        mock_validate_sub_cat.return_value = False

        result_sub_cat = sub_cat._process_single_file_sub_cat(
            mock_file_sub_cat,
            mock_s3_resource_sub_cat,
            "2024-01-01",
            mock_context_sub_cat,
        )

        assert result_sub_cat is False

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._validate_file_extension_sub_cat"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._download_and_parse_excel_sub_cat"
    )
    def test_process_single_file_sub_cat_download_failure(
        self, mock_download_sub_cat: Any, mock_validate_sub_cat: Any
    ) -> None:
        """Test processing with download failure."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "test_sub_cat.xlsx"
        mock_s3_resource_sub_cat = MagicMock()

        mock_validate_sub_cat.return_value = True
        mock_download_sub_cat.return_value = (False, None, 0)

        result_sub_cat = sub_cat._process_single_file_sub_cat(
            mock_file_sub_cat,
            mock_s3_resource_sub_cat,
            "2024-01-01",
            mock_context_sub_cat,
        )

        assert result_sub_cat is False

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._validate_file_extension_sub_cat"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._download_and_parse_excel_sub_cat"
    )
    def test_process_single_file_sub_cat_file_not_found_error(
        self, mock_download_sub_cat: Any, mock_validate_sub_cat: Any
    ) -> None:
        """Test FileNotFoundError handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "test_sub_cat.xlsx"
        mock_s3_resource_sub_cat = MagicMock()

        mock_validate_sub_cat.return_value = True
        mock_download_sub_cat.side_effect = FileNotFoundError("Not found")

        result_sub_cat = sub_cat._process_single_file_sub_cat(
            mock_file_sub_cat,
            mock_s3_resource_sub_cat,
            "2024-01-01",
            mock_context_sub_cat,
        )

        assert result_sub_cat is False

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._validate_file_extension_sub_cat"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._download_and_parse_excel_sub_cat"
    )
    def test_process_single_file_sub_cat_runtime_error(
        self, mock_download_sub_cat: Any, mock_validate_sub_cat: Any
    ) -> None:
        """Test RuntimeError handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_file_sub_cat = MagicMock()
        mock_file_sub_cat.name = "test_sub_cat.xlsx"
        mock_s3_resource_sub_cat = MagicMock()

        mock_validate_sub_cat.return_value = True
        mock_download_sub_cat.side_effect = RuntimeError("Processing error")

        result_sub_cat = sub_cat._process_single_file_sub_cat(
            mock_file_sub_cat,
            mock_s3_resource_sub_cat,
            "2024-01-01",
            mock_context_sub_cat,
        )

        assert result_sub_cat is False


class TestProcessFilesWithPrefixSubCat:
    """Test suite for _process_files_with_prefix_sub_cat function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._process_single_file_sub_cat"
    )
    def test_process_files_with_prefix_sub_cat_all_success(
        self, mock_process_sub_cat: Any
    ) -> None:
        """Test processing all files successfully."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_s3_resource_sub_cat = MagicMock()
        mock_file1_sub_cat = MagicMock()
        mock_file2_sub_cat = MagicMock()
        files_sub_cat = [mock_file1_sub_cat, mock_file2_sub_cat]

        mock_process_sub_cat.return_value = True

        processed_sub_cat, skipped_sub_cat = (
            sub_cat._process_files_with_prefix_sub_cat(
                files_sub_cat,
                mock_s3_resource_sub_cat,
                "2024-01-01",
                mock_context_sub_cat,
            )
        )

        assert processed_sub_cat == 2
        assert skipped_sub_cat == 0

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._process_single_file_sub_cat"
    )
    def test_process_files_with_prefix_sub_cat_mixed_results(
        self, mock_process_sub_cat: Any
    ) -> None:
        """Test processing with mixed success/failure."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_s3_resource_sub_cat = MagicMock()
        mock_file1_sub_cat = MagicMock()
        mock_file2_sub_cat = MagicMock()
        mock_file3_sub_cat = MagicMock()
        files_sub_cat = [
            mock_file1_sub_cat,
            mock_file2_sub_cat,
            mock_file3_sub_cat,
        ]

        mock_process_sub_cat.side_effect = [True, False, True]

        processed_sub_cat, skipped_sub_cat = (
            sub_cat._process_files_with_prefix_sub_cat(
                files_sub_cat,
                mock_s3_resource_sub_cat,
                "2024-01-01",
                mock_context_sub_cat,
            )
        )

        assert processed_sub_cat == 2
        assert skipped_sub_cat == 1

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._process_single_file_sub_cat"
    )
    def test_process_files_with_prefix_sub_cat_file_not_found_error(
        self, mock_process_sub_cat: Any
    ) -> None:
        """Test FileNotFoundError handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_s3_resource_sub_cat = MagicMock()
        mock_file1_sub_cat = MagicMock()
        mock_file2_sub_cat = MagicMock()
        files_sub_cat = [mock_file1_sub_cat, mock_file2_sub_cat]

        mock_process_sub_cat.side_effect = [
            FileNotFoundError("Not found"),
            True,
        ]

        processed_sub_cat, skipped_sub_cat = (
            sub_cat._process_files_with_prefix_sub_cat(
                files_sub_cat,
                mock_s3_resource_sub_cat,
                "2024-01-01",
                mock_context_sub_cat,
            )
        )

        assert processed_sub_cat == 1
        assert skipped_sub_cat == 1


class TestSetupSnowflakeStageAndFormatsSubCat:
    """Test suite for _setup_snowflake_stage_and_formats_sub_cat function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.create_stage_in_snowflake"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.create_file_formats"
    )
    def test_setup_snowflake_stage_and_formats_sub_cat_success(
        self, mock_create_formats_sub_cat: Any, mock_create_stage_sub_cat: Any
    ) -> None:
        """Test successful setup."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_stage_params_sub_cat = MagicMock()
        mock_file_format_params_sub_cat = MagicMock()

        result_sub_cat = sub_cat._setup_snowflake_stage_and_formats_sub_cat(
            mock_stage_params_sub_cat,
            mock_file_format_params_sub_cat,
            mock_context_sub_cat,
        )

        assert result_sub_cat is True
        mock_create_stage_sub_cat.assert_called_once_with(
            mock_stage_params_sub_cat
        )
        mock_create_formats_sub_cat.assert_called_once_with(
            mock_file_format_params_sub_cat
        )

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.create_stage_in_snowflake"
    )
    def test_setup_snowflake_stage_and_formats_sub_cat_database_error(
        self, mock_create_stage_sub_cat: Any
    ) -> None:
        """Test DatabaseError handling."""

        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_stage_params_sub_cat = MagicMock()
        mock_file_format_params_sub_cat = MagicMock()

        mock_create_stage_sub_cat.side_effect = DatabaseError("DB error")

        result_sub_cat = sub_cat._setup_snowflake_stage_and_formats_sub_cat(
            mock_stage_params_sub_cat,
            mock_file_format_params_sub_cat,
            mock_context_sub_cat,
        )

        assert result_sub_cat is False

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.create_stage_in_snowflake"
    )
    def test_setup_snowflake_stage_and_formats_sub_cat_runtime_error(
        self, mock_create_stage_sub_cat: Any
    ) -> None:
        """Test RuntimeError handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_stage_params_sub_cat = MagicMock()
        mock_file_format_params_sub_cat = MagicMock()

        mock_create_stage_sub_cat.side_effect = RuntimeError("Setup failed")

        result_sub_cat = sub_cat._setup_snowflake_stage_and_formats_sub_cat(
            mock_stage_params_sub_cat,
            mock_file_format_params_sub_cat,
            mock_context_sub_cat,
        )

        assert result_sub_cat is False


class TestBuildTableParamsSubCat:
    """Test suite for _build_table_params_sub_cat function."""

    def test_build_table_params_sub_cat(self) -> None:
        """Test table params building."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_connection_sub_cat = MagicMock()

        result_sub_cat = sub_cat._build_table_params_sub_cat(
            "2024-01-01", mock_context_sub_cat, mock_connection_sub_cat
        )

        assert isinstance(result_sub_cat, sub_cat.TableParams)
        assert result_sub_cat.date_folder == "2024-01-01"
        assert result_sub_cat.report_name == "SUB_CATEGORY"


class TestLoadToSnowflakeSubCat:
    """Test suite for _load_to_snowflake_sub_cat function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.create_table_from_all_file"
    )
    def test_load_to_snowflake_sub_cat_success(
        self, mock_create_table_sub_cat: Any
    ) -> None:
        """Test successful load."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_table_params_sub_cat = MagicMock()
        mock_s3_resource_sub_cat = MagicMock()

        result_sub_cat = sub_cat._load_to_snowflake_sub_cat(
            mock_table_params_sub_cat,
            mock_s3_resource_sub_cat,
            mock_context_sub_cat,
        )

        assert result_sub_cat is True
        mock_create_table_sub_cat.assert_called_once_with(
            mock_table_params_sub_cat, mock_s3_resource_sub_cat
        )

    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category.create_table_from_all_file"
    )
    def test_load_to_snowflake_sub_cat_runtime_error(
        self, mock_create_table_sub_cat: Any
    ) -> None:
        """Test RuntimeError handling."""
        mock_context_sub_cat = MagicMock(spec=AssetExecutionContext)
        mock_context_sub_cat.log = MagicMock()
        mock_table_params_sub_cat = MagicMock()
        mock_s3_resource_sub_cat = MagicMock()

        mock_create_table_sub_cat.side_effect = RuntimeError("Load failed")

        result_sub_cat = sub_cat._load_to_snowflake_sub_cat(
            mock_table_params_sub_cat,
            mock_s3_resource_sub_cat,
            mock_context_sub_cat,
        )

        assert result_sub_cat is False


class TestSubCatSharepointToS3Asset:
    """Test suite for sub_cat_sharepoint_to_s3 asset."""

    def test_sub_cat_sharepoint_to_s3_success(self, mocker: Any) -> None:
        """Test successful SharePoint to S3 execution."""
        mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category.load_dotenv"
        )
        mock_get_folder_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category._get_sharepoint_sub_folder_sub_cat"
        )
        mock_get_files_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category._get_files_from_sub_folder_sub_cat"
        )
        mock_filter_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category._filter_files_by_prefix_sub_cat"
        )
        mock_process_sub_cat = mocker.patch(
            "sharkninja.apac_supply_chain.assets.sub_category._process_files_with_prefix_sub_cat"
        )

        mock_context_sub_cat = build_asset_context()
        mock_s3_resource_sub_cat = MagicMock()

        mock_sub_folder_sub_cat = MagicMock()
        mock_get_folder_sub_cat.return_value = mock_sub_folder_sub_cat

        mock_file_sub_cat = MagicMock()
        mock_get_files_sub_cat.return_value = [mock_file_sub_cat]

        mock_filter_sub_cat.return_value = ([mock_file_sub_cat], 0)
        mock_process_sub_cat.return_value = (1, 0)

        sub_cat.sub_cat_sharepoint_to_s3(
            mock_context_sub_cat, mock_s3_resource_sub_cat
        )

        mock_get_folder_sub_cat.assert_called_once()
        mock_get_files_sub_cat.assert_called_once()
        mock_filter_sub_cat.assert_called_once()
        mock_process_sub_cat.assert_called_once()

    @patch("sharkninja.apac_supply_chain.assets.sub_category.load_dotenv")
    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._get_sharepoint_sub_folder_sub_cat"
    )
    def test_sub_cat_sharepoint_to_s3_value_error(
        self,
        mock_get_folder_sub_cat: Any,
        mock_load_env_sub_cat: Any,  # pylint: disable=unused-argument
    ) -> None:
        """Test ValueError handling."""
        mock_context_sub_cat = build_asset_context()
        mock_s3_resource_sub_cat = MagicMock()

        mock_get_folder_sub_cat.side_effect = ValueError("Folder not found")

        with pytest.raises(ValueError):
            sub_cat.sub_cat_sharepoint_to_s3(
                mock_context_sub_cat, mock_s3_resource_sub_cat
            )

    @patch("sharkninja.apac_supply_chain.assets.sub_category.load_dotenv")
    @patch(
        "sharkninja.apac_supply_chain.assets.sub_category._get_sharepoint_sub_folder_sub_cat"
    )
    def test_sub_cat_sharepoint_to_s3_runtime_error(
        self,
        mock_get_folder_sub_cat: Any,
        mock_load_env_sub_cat: Any,  # pylint: disable=unused-argument
    ) -> None:
        """Test RuntimeError handling."""
        mock_context_sub_cat = build_asset_context()
        mock_s3_resource_sub_cat = MagicMock()

        mock_get_folder_sub_cat.side_effect = RuntimeError("Connection error")

        with pytest.raises(RuntimeError):
            sub_cat.sub_cat_sharepoint_to_s3(
                mock_context_sub_cat, mock_s3_resource_sub_cat
            )
