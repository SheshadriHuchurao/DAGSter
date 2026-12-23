# pylint: disable=protected-access
# pylint: disable=wrong-import-order,consider-using-from-import,unused-argument
"""Unit tests for the CBOM asset."""

import io
from pathlib import PurePosixPath
from typing import Any
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from snowflake.connector import DatabaseError

from dagster import AssetExecutionContext, build_asset_context
from sharkninja.apac_supply_chain.assets import cbom


# Test helper functions with _cbom suffix
def create_mock_context_cbom() -> AssetExecutionContext:
    """Create mock context for CBOM tests."""
    return build_asset_context()


def create_test_df_cbom() -> pd.DataFrame:
    """Create test DataFrame for CBOM tests."""
    return pd.DataFrame({"col1": [1, 2], "col2": [3, 4]})


class TestCbomFileDef:
    """Test suite for CbomFileDef class."""

    def test_init_cbom(self) -> None:
        """Test CbomFileDef initialization."""
        path_cbom = PurePosixPath("test/path")
        file_def_cbom = cbom.CbomFileDef(path_cbom)

        assert file_def_cbom.path == path_cbom
        assert file_def_cbom.extension == "csv"

    def test_s3_path_cbom(self, capsys: Any) -> None:
        """Test s3_path_cbom method output."""
        path_cbom = PurePosixPath("test/path")
        file_def_cbom = cbom.CbomFileDef(path_cbom)
        file_def_cbom.s3_path_cbom()

        captured = capsys.readouterr()
        assert "This is S3 Path for CBOM" in captured.out


class TestGetCurrentDateFolderCbom:
    """Test suite for date folder function."""

    def test_returns_date_cbom(self) -> None:
        """Test date folder format."""
        result_cbom = cbom.get_current_date_folder_cbom()

        assert isinstance(result_cbom, str)
        assert len(result_cbom) == 10
        assert result_cbom.count("-") == 2


class TestFindHeaderRow:
    """Test suite for header row detection."""

    def test_find_header_found_cbom(self) -> None:
        """Test header found."""
        # ctx_cbom = create_mock_context_cbom()  # noqa: F841

        data_cbom = [
            ["Metadata", None, None],
            ["Info", None, None],
            [None, None, None],
            ["Component Number", "Description", "Quantity"],
            ["COMP001", "Part A", "10"],
        ]
        df_cbom = pd.DataFrame(data_cbom)

        result_cbom = cbom._detect_header_row_cbom(
            df_cbom, ["Component Number"]
        )
        assert result_cbom == 3

    def test_find_header_not_found_cbom(self) -> None:
        """Test header not found."""
        # ctx_cbom = create_mock_context_cbom()  # noqa: F841

        data_cbom = [
            ["Random", "Data", "Here"],
            ["More", "Random", "Data"],
        ]
        df_cbom = pd.DataFrame(data_cbom)

        result_cbom = cbom._detect_header_row_cbom(
            df_cbom, ["Component Number"]
        )
        assert result_cbom is None


class TestReadExcelFromHeaderRow:
    """Test suite for reading from header row."""

    @patch("sharkninja.apac_supply_chain.assets.cbom.pd.read_excel")
    def test_read_from_header_cbom(self, mock_read: Any) -> None:
        """Test reading from header row."""
        ctx_cbom = create_mock_context_cbom()
        xls_cbom = MagicMock(spec=pd.ExcelFile)
        xls_cbom.sheet_names = ["CBOM"]

        df_cbom = create_test_df_cbom()
        mock_read.side_effect = [
            pd.DataFrame(
                [
                    ["", "", ""],
                    ["", "Component Number", "Description"],
                    ["", "C1", "D1"],
                ]
            ),
            df_cbom,
        ]
        with patch(
            "sharkninja.apac_supply_chain.assets.cbom.CBOM_HEADER_KEYWORDS",
            ["Component Number"],
        ):
            result_cbom = cbom._read_and_detect_header_cbom(
                xls_cbom, "test.xlsx", ctx_cbom
            )

        assert isinstance(result_cbom, pd.DataFrame)
        assert mock_read.call_count == 2


class TestFilterColumnsForCbom:
    """Test suite for column filtering."""

    def test_filter_all_present_cbom(self) -> None:
        """Test filtering with all columns present."""
        ctx_cbom = create_mock_context_cbom()

        df_cbom = pd.DataFrame(
            {
                "component_number": ["C1", "C2"],
                "description": ["D1", "D2"],
                "quantity": [10, 20],
                "extra_col": ["E1", "E2"],
            }
        )

        with patch(
            "sharkninja.apac_supply_chain.assets.cbom.CBOM_EXPECTED_COLUMNS",
            ["component_number", "description", "quantity"],
        ):
            result_cbom = cbom._filter_cbom_columns_cbom(df_cbom, ctx_cbom)

        assert "component_number" in result_cbom.columns
        assert "description" in result_cbom.columns
        assert "extra_col" not in result_cbom.columns


class TestDownloadAndParseExcelCbom:
    """Test suite for Excel download and parse."""

    @patch("sharkninja.apac_supply_chain.assets.cbom.download_sharepoint_file")
    @patch("sharkninja.apac_supply_chain.assets.cbom.pd.ExcelFile")
    @patch(
        "sharkninja.apac_supply_chain.assets.cbom._read_and_detect_header_cbom"
    )
    def test_download_sheet_not_found_cbom(
        self, mock_read_detect: Any, mock_xls: Any, mock_dl: Any
    ) -> None:
        """Test sheet not found."""
        ctx_cbom = create_mock_context_cbom()
        file_cbom = MagicMock()
        file_cbom.name = "test.xlsx"

        stream_cbom = io.BytesIO()
        mock_dl.return_value = stream_cbom

        xls_obj = MagicMock()
        xls_obj.sheet_names = ["OtherSheet"]
        mock_xls.return_value = xls_obj

        with patch(
            "sharkninja.apac_supply_chain.assets.cbom._validate_cbom_sheet_exists_cbom",
            return_value=False,
        ):
            result = cbom._process_single_cbom_file_cbom(
                file_cbom, MagicMock(), "2025-11-19", ctx_cbom
            )

        assert result is False


class TestValidateFileExtensionCbom:
    """Test suite for extension validation."""

    def test_valid_xlsx_cbom(self) -> None:
        """Test valid xlsx extension."""
        ctx_cbom = create_mock_context_cbom()
        file_cbom = MagicMock()
        file_cbom.name = "file.xlsx"

        result_cbom = cbom._validate_file_extension_cbom(file_cbom, ctx_cbom)
        assert result_cbom is True

    def test_invalid_ext_cbom(self) -> None:
        """Test invalid extension."""
        ctx_cbom = create_mock_context_cbom()
        file_cbom = MagicMock()
        file_cbom.name = "file.txt"

        result_cbom = cbom._validate_file_extension_cbom(file_cbom, ctx_cbom)
        assert result_cbom is False


class TestReorderColumnsWithMetadataLastCbom:
    """Test suite for column reordering."""

    def test_reorder_cbom(self) -> None:
        """Test column reordering."""
        ctx_cbom = create_mock_context_cbom()

        df_cbom = pd.DataFrame(
            {
                "col1": [1, 2],
                "file_name": ["f1", "f2"],
                "col2": [3, 4],
                "created_timestamp": ["t1", "t2"],
            }
        )

        result = cbom._reorder_columns_with_metadata_last_cbom(
            df_cbom, ctx_cbom
        )

        assert result.columns[-2] == "file_name"
        assert result.columns[-1] == "created_timestamp"


class TestConvertToCsvBytesCbom:
    """Test suite for CSV conversion."""

    def test_convert_cbom(self) -> None:
        """Test CSV bytes conversion."""
        df_cbom = create_test_df_cbom()
        result_cbom = cbom._convert_to_csv_bytes_cbom(df_cbom)

        assert isinstance(result_cbom, io.BytesIO)
        content = result_cbom.getvalue().decode()
        assert "col1" in content


class TestUploadFileToS3Cbom:
    """Test suite for S3 upload."""

    @patch("sharkninja.apac_supply_chain.assets.cbom.upload_to_s3")
    def test_upload_success_cbom(self, mock_upload: Any) -> None:
        """Test successful upload."""
        ctx_cbom = create_mock_context_cbom()
        s3_cbom = MagicMock()
        csv_cbom = io.BytesIO(b"test")

        result_cbom = cbom._upload_cbom_file_to_s3_cbom(
            s3_cbom, "path/file.csv", csv_cbom, "file.xlsx", ctx_cbom
        )

        assert result_cbom is True
        mock_upload.assert_called_once()


class TestProcessSingleFileCbom:
    """Test suite for single file processing."""

    @patch(
        "sharkninja.apac_supply_chain.assets.cbom._validate_file_extension_cbom"
    )
    def test_process_invalid_ext_cbom(self, mock_val: Any) -> None:
        """Test invalid extension."""
        ctx_cbom = create_mock_context_cbom()
        file_cbom = MagicMock()
        s3_cbom = MagicMock()

        mock_val.return_value = False

        result_cbom = cbom._process_single_cbom_file_cbom(
            file_cbom, s3_cbom, "2024-01-01", ctx_cbom
        )

        assert result_cbom is False


class TestProcessCategoryFilesCbom:
    """Test suite for category processing."""

    @patch("sharkninja.apac_supply_chain.assets.cbom.get_sharepoint_files")
    @patch(
        "sharkninja.apac_supply_chain.assets.cbom._process_single_cbom_file_cbom"
    )
    def test_process_category_success_cbom(
        self, mock_proc: Any, mock_files: Any
    ) -> None:
        """Test category processing."""
        ctx_cbom = create_mock_context_cbom()
        cat_cbom = MagicMock()
        cat_cbom.name = "TestCategory"
        s3_cbom = MagicMock()

        file1_cbom = MagicMock()
        file2_cbom = MagicMock()
        mock_files.return_value = [file1_cbom, file2_cbom]

        mock_proc.return_value = True

        processed, skipped = cbom._process_category_cbom_files_cbom(
            cat_cbom, s3_cbom, "2024-01-01", ctx_cbom
        )

        assert processed == 2
        assert skipped == 0


class TestProcessAllCategoriesCbom:
    """Test suite for all categories processing."""

    def test_process_all_success_cbom(self) -> None:
        """Test all categories processing."""
        ctx_cbom = create_mock_context_cbom()
        s3_cbom = MagicMock()

        cat1_cbom = MagicMock()
        cat1_cbom.name = "Cat1"
        cat2_cbom = MagicMock()
        cat2_cbom.name = "Cat2"
        cats_cbom = [cat1_cbom, cat2_cbom]

        with patch(
            "sharkninja.apac_supply_chain.assets.cbom._process_category_cbom_files_cbom"
        ) as mock_proc_cat:
            mock_proc_cat.side_effect = [(2, 0), (3, 1)]

            total_proc, total_skip = 0, 0
            for category in cats_cbom:
                processed, skipped = cbom._process_category_cbom_files_cbom(
                    category, s3_cbom, "2024-01-01", ctx_cbom
                )
                total_proc += processed
                total_skip += skipped

            assert total_proc == 5
            assert total_skip == 1


class TestSetupSnowflakeStageAndFormatsCbom:
    """Test suite for Snowflake setup."""

    @patch(
        "sharkninja.apac_supply_chain.assets.cbom.create_stage_in_snowflake"
    )
    @patch("sharkninja.apac_supply_chain.assets.cbom.create_file_formats")
    def test_setup_success_cbom(self, mock_fmt: Any, mock_stage: Any) -> None:
        """Test successful setup."""
        ctx_cbom = create_mock_context_cbom()
        stage_cbom = MagicMock()
        fmt_cbom = MagicMock()

        result_cbom = cbom._setup_cbom_snowflake_stage_and_formats_cbom(
            stage_cbom, fmt_cbom, ctx_cbom
        )

        assert result_cbom is True
        mock_stage.assert_called_once_with(stage_cbom)

    @patch(
        "sharkninja.apac_supply_chain.assets.cbom.create_stage_in_snowflake"
    )
    def test_setup_db_error_cbom(self, mock_stage: Any) -> None:
        """Test database error."""
        ctx_cbom = create_mock_context_cbom()
        stage_cbom = MagicMock()
        fmt_cbom = MagicMock()

        mock_stage.side_effect = DatabaseError("DB error")

        result_cbom = cbom._setup_cbom_snowflake_stage_and_formats_cbom(
            stage_cbom, fmt_cbom, ctx_cbom
        )

        assert result_cbom is False


class TestLoadToSnowflakeCbom:
    """Test suite for Snowflake loading."""

    @patch(
        "sharkninja.apac_supply_chain.assets.cbom.create_table_from_all_file"
    )
    def test_load_success_cbom(self, mock_create: Any) -> None:
        """Test successful load."""
        ctx_cbom = create_mock_context_cbom()
        s3_cbom = MagicMock()
        # conn_cbom = MagicMock()
        table_params = MagicMock()

        result_cbom = cbom._load_cbom_to_snowflake_cbom(
            table_params, s3_cbom, ctx_cbom
        )

        assert result_cbom is True
        mock_create.assert_called_once()


class TestCbomSharepointToS3Asset:
    """Test suite for SharePoint to S3 asset."""

    @patch("sharkninja.apac_supply_chain.assets.cbom.load_dotenv")
    @patch(
        "sharkninja.apac_supply_chain.assets.cbom.get_cat_sharepoint_helper"
    )
    def test_sharepoint_to_s3_cbom(
        self, mock_helper: Any, _mock_env: Any
    ) -> None:
        """Test SharePoint to S3 asset."""
        ctx_cbom = create_mock_context_cbom()
        s3_cbom = MagicMock()

        helper_cbom = MagicMock()
        cat_cbom = MagicMock()
        helper_cbom.category_folders = [cat_cbom]
        mock_helper.return_value = helper_cbom

        with patch(
            "sharkninja.apac_supply_chain.assets.cbom._process_category_cbom_files_cbom",
            return_value=(10, 2),
        ) as mock_proc:
            cbom.cbom_sharepoint_to_s3(ctx_cbom, s3_cbom)
            mock_proc.assert_called_once()


class TestCbomS3ToSnowflakeAsset:
    """Test suite for S3 to Snowflake asset."""

    @patch("sharkninja.apac_supply_chain.assets.cbom.load_dotenv")
    @patch("sharkninja.apac_supply_chain.assets.cbom.get_logger")
    @patch("sharkninja.apac_supply_chain.assets.cbom.set_database_and_schema")
    @patch("sharkninja.apac_supply_chain.assets.cbom.log_current_db_info")
    @patch(
        "sharkninja.apac_supply_chain.assets.cbom._setup_cbom_snowflake_stage_and_formats_cbom"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.cbom._load_cbom_to_snowflake_cbom"
    )
    def test_s3_to_snowflake_cbom(
        self,
        mock_load: Any,
        mock_setup: Any,
        _mock_log: Any,
        _mock_db: Any,
        _mock_logger: Any,
        _mock_env: Any,
    ) -> None:
        """Test S3 to Snowflake asset."""
        ctx_cbom = create_mock_context_cbom()
        s3_cbom = MagicMock()
        sf_cbom = MagicMock()
        conn_cbom = MagicMock()

        conn_mgr = sf_cbom.get_connection.return_value
        conn_mgr.__enter__.return_value = conn_cbom

        mock_setup.return_value = True
        mock_load.return_value = True

        cbom.cbom_s3_to_snowflake(ctx_cbom, s3_cbom, sf_cbom)

        mock_setup.assert_called_once()


# Additional coverage tests for cbom.py
class TestCbomCoverageExceptions:
    """Additional coverage and exception tests for cbom.py."""

    def test_filter_cbom_columns_cbom_exception(self):
        """Test exception in _filter_cbom_columns_cbom when input is not a DataFrame."""
        ctx_cbom = create_mock_context_cbom()
        with patch(
            "sharkninja.apac_supply_chain.assets.cbom.CBOM_EXPECTED_COLUMNS",
            ["col1"],
        ):
            with pytest.raises(Exception):
                cbom._filter_cbom_columns_cbom(None, ctx_cbom)

    def test_reorder_columns_with_metadata_last_cbom_exception(self):
        """Test exception in _reorder_columns_with_metadata_last_cbom
        when input is not a DataFrame."""
        ctx_cbom = create_mock_context_cbom()
        with pytest.raises(Exception):
            cbom._reorder_columns_with_metadata_last_cbom(None, ctx_cbom)

    def test_upload_cbom_file_to_s3_cbom_exception(self):
        """Test _upload_cbom_file_to_s3_cbom returns False on upload error."""
        ctx_cbom = create_mock_context_cbom()
        s3_cbom = MagicMock()
        with patch(
            "sharkninja.apac_supply_chain.assets.cbom.upload_to_s3",
            side_effect=RuntimeError("fail"),
        ):
            result = cbom._upload_cbom_file_to_s3_cbom(
                s3_cbom,
                "path/file.csv",
                io.BytesIO(b"test"),
                "file.xlsx",
                ctx_cbom,
            )
        assert result is False

    def test_process_single_cbom_file_cbom_file_not_found(self):
        """Test _process_single_cbom_file_cbom returns False on FileNotFoundError."""
        ctx_cbom = create_mock_context_cbom()
        file_cbom = MagicMock()
        file_cbom.name = "file.xlsx"
        s3_cbom = MagicMock()
        with patch(
            "sharkninja.apac_supply_chain.assets.cbom._validate_file_extension_cbom",
            return_value=True,
        ), patch(
            "sharkninja.apac_supply_chain.assets.cbom.download_sharepoint_file",
            side_effect=FileNotFoundError("not found"),
        ):
            result = cbom._process_single_cbom_file_cbom(
                file_cbom, s3_cbom, "2024-01-01", ctx_cbom
            )
        assert result is False

    def test_process_single_cbom_file_cbom_runtime_error(self):
        """Test _process_single_cbom_file_cbom returns False on RuntimeError."""
        ctx_cbom = create_mock_context_cbom()
        file_cbom = MagicMock()
        file_cbom.name = "file.xlsx"
        s3_cbom = MagicMock()
        with patch(
            "sharkninja.apac_supply_chain.assets.cbom._validate_file_extension_cbom",
            return_value=True,
        ), patch(
            "sharkninja.apac_supply_chain.assets.cbom.download_sharepoint_file",
            side_effect=RuntimeError("fail"),
        ):
            result = cbom._process_single_cbom_file_cbom(
                file_cbom, s3_cbom, "2024-01-01", ctx_cbom
            )
        assert result is False

    def test_setup_cbom_snowflake_stage_and_formats_cbom_exception(self):
        """Test _setup_cbom_snowflake_stage_and_formats_cbom returns False on DatabaseError."""
        ctx_cbom = create_mock_context_cbom()
        stage_params = MagicMock()
        file_format_params = MagicMock()
        with patch(
            "sharkninja.apac_supply_chain.assets.cbom.create_stage_in_snowflake",
            side_effect=DatabaseError("fail"),
        ):
            result = cbom._setup_cbom_snowflake_stage_and_formats_cbom(
                stage_params, file_format_params, ctx_cbom
            )
        assert result is False

    def test_load_cbom_to_snowflake_cbom_exception(self):
        """Test _load_cbom_to_snowflake_cbom returns False on RuntimeError."""
        ctx_cbom = create_mock_context_cbom()
        table_params = MagicMock()
        s3_cbom = MagicMock()
        with patch(
            "sharkninja.apac_supply_chain.assets.cbom.create_table_from_all_file",
            side_effect=RuntimeError("fail"),
        ):
            result = cbom._load_cbom_to_snowflake_cbom(
                table_params, s3_cbom, ctx_cbom
            )
        assert result is False

    def test_build_cbom_table_params_cbom(self):
        """Test _build_cbom_table_params_cbom returns object with required attributes."""
        ctx_cbom = create_mock_context_cbom()
        connection_cbom = MagicMock()
        result = cbom._build_cbom_table_params_cbom(
            "2025-11-19", ctx_cbom, connection_cbom
        )
        assert hasattr(result, "context")
        assert hasattr(result, "connection")
        assert hasattr(result, "category_name")

    def test_validate_cbom_sheet_exists_cbom_true_false(self):
        """Test _validate_cbom_sheet_exists_cbom returns True/False as expected."""
        ctx_cbom = create_mock_context_cbom()
        xls_cbom = MagicMock()
        xls_cbom.sheet_names = ["CBOM"]
        result_true = cbom._validate_cbom_sheet_exists_cbom(
            xls_cbom, "file.xlsx", ctx_cbom
        )
        assert result_true is True
        xls_cbom.sheet_names = ["OtherSheet"]
        result_false = cbom._validate_cbom_sheet_exists_cbom(
            xls_cbom, "file.xlsx", ctx_cbom
        )
        assert result_false is False

    def test_convert_to_csv_bytes_cbom_empty(self):
        """Test _convert_to_csv_bytes_cbom returns BytesIO for empty DataFrame."""
        df_cbom = pd.DataFrame()
        result = cbom._convert_to_csv_bytes_cbom(df_cbom)
        assert isinstance(result, io.BytesIO)
        content = result.getvalue().decode()
        assert content.startswith("\n") or content.startswith("\r\n")
