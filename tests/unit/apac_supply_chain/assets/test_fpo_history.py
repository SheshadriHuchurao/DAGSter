# pylint: disable=protected-access
"""Unit tests for fpo_history module - targeting 90%+ coverage."""

import io
from pathlib import PurePosixPath
from typing import Any
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from snowflake.connector.errors import DatabaseError

import sharkninja.apac_supply_chain.assets.fpo_history as fpo
from dagster import build_asset_context


def create_mock_context() -> MagicMock:
    """Create mock context for tests."""
    ctx = MagicMock()
    ctx.log = MagicMock()
    return ctx


def create_test_df() -> pd.DataFrame:
    """Create test DataFrame."""
    return pd.DataFrame({"col1": [1, 2], "col2": [3, 4]})


class TestFpoHistoryFileDef:
    """Test suite for FpoHistoryFileDef class."""

    def test_init(self) -> None:
        """Test FpoHistoryFileDef initialization."""
        path = PurePosixPath("test/path")
        file_def = fpo.FpoHistoryFileDef(path)

        assert file_def.path == path
        assert file_def.extension == "csv"


class TestAlignColumnsWithSchema:
    """Test suite for _align_columns_with_schema function."""

    def test_align_with_missing_columns(self) -> None:
        """Test alignment with missing columns."""
        ctx = create_mock_context()
        df = pd.DataFrame({"col1": [1, 2]})

        with patch.object(
            fpo, "FPO_DAILY_EXPECTED_COLUMNS", ["col1", "col2", "col3"]
        ):
            result = fpo._align_columns_with_schema(df, ctx)
            assert "col2" in result.columns
            assert "col3" in result.columns
            assert result["col2"].isna().all()

    def test_align_with_extra_columns(self) -> None:
        """Test alignment with extra columns."""
        ctx = create_mock_context()
        df = pd.DataFrame({"col1": [1, 2], "col2": [3, 4], "extra": [5, 6]})

        with patch.object(fpo, "FPO_DAILY_EXPECTED_COLUMNS", ["col1", "col2"]):
            result = fpo._align_columns_with_schema(df, ctx)
            assert "extra" not in result.columns
            assert list(result.columns) == ["col1", "col2"]

    def test_align_preserves_sheet_name(self) -> None:
        """Test that sheet_name is preserved."""
        ctx = create_mock_context()
        df = pd.DataFrame(
            {"col1": [1, 2], "sheet_name": ["2024", "2024"], "col2": [3, 4]}
        )

        with patch.object(fpo, "FPO_DAILY_EXPECTED_COLUMNS", ["col1", "col2"]):
            result = fpo._align_columns_with_schema(df, ctx)
            assert "sheet_name" in result.columns
            assert result.columns[-1] == "sheet_name"


class TestGetSharepointFolder:
    """Test suite for _get_sharepoint_folder function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.get_sharepoint_resource"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.get_sharepoint_site"
    )
    def test_get_folder_success(
        self, mock_site: Any, mock_resource: Any
    ) -> None:
        """Test successful folder access."""
        ctx = create_mock_context()

        sp = MagicMock()
        mock_resource.return_value = sp

        site = MagicMock()
        mock_site.return_value = site

        docs = MagicMock()
        site.lists = {"Documents": docs}

        root = MagicMock()
        root.name = fpo.FPO_SHAREPOINT_ROOT_FOLDER
        query_result = docs.drive.root.get_folders()
        query_result.execute_query.return_value = [root]

        sub = MagicMock()
        path_result = root.get_by_path()
        path_result.get().execute_query.return_value = sub

        result = fpo._get_sharepoint_folder(ctx)
        assert result == sub

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.get_sharepoint_resource"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.get_sharepoint_site"
    )
    def test_get_folder_with_subfolder(
        self, mock_site: Any, mock_resource: Any
    ) -> None:
        """Test folder access with subfolder."""
        ctx = create_mock_context()

        sp = MagicMock()
        mock_resource.return_value = sp

        site = MagicMock()
        mock_site.return_value = site

        docs = MagicMock()
        site.lists = {"Documents": docs}

        root = MagicMock()
        root.name = fpo.FPO_SHAREPOINT_ROOT_FOLDER
        query_result = docs.drive.root.get_folders()
        query_result.execute_query.return_value = [root]

        sub = MagicMock()
        sub2 = MagicMock()
        path_result = root.get_by_path()
        path_result.get().execute_query.return_value = sub
        path_result2 = sub.get_by_path()
        path_result2.get().execute_query.return_value = sub2

        result = fpo._get_sharepoint_folder(ctx, "subfolder")
        assert result == sub2

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.get_sharepoint_resource"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.get_sharepoint_site"
    )
    def test_get_folder_not_found(
        self, mock_site: Any, _mock_resource: Any
    ) -> None:
        """Test folder not found error."""
        ctx = create_mock_context()

        site = MagicMock()
        mock_site.return_value = site

        docs = MagicMock()
        site.lists = {"Documents": docs}

        query_result = docs.drive.root.get_folders()
        query_result.execute_query.return_value = []

        with pytest.raises(ValueError):
            fpo._get_sharepoint_folder(ctx)


class TestGetFilesFromFolder:
    """Test suite for _get_files_from_folder function."""

    def test_get_files_success(self) -> None:
        """Test successful file retrieval."""
        ctx = create_mock_context()
        folder = MagicMock()

        file1 = MagicMock()
        file1.name = "file1.xlsx"
        file2 = MagicMock()
        file2.name = "file2.xlsx"

        query_result = folder.get_files()
        query_result.execute_query.return_value = [file1, file2]

        result = fpo._get_files_from_folder(ctx, folder, "test_folder")

        assert len(result) == 2
        assert result[0] == file1

    def test_get_files_runtime_error(self) -> None:
        """Test RuntimeError in file retrieval."""
        ctx = create_mock_context()
        folder = MagicMock()
        folder.get_files.side_effect = RuntimeError("File error")

        with pytest.raises(RuntimeError):
            fpo._get_files_from_folder(ctx, folder, "test_folder")


class TestFilterFilesByPrefix:
    """Test suite for _filter_files_by_prefix function."""

    def test_filter_matches(self) -> None:
        """Test filtering with matches."""
        ctx = create_mock_context()

        f1 = MagicMock()
        f1.name = f"{fpo.FPO_HISTORY_FILE_NAME_PREFIX}file1.xlsx"
        f2 = MagicMock()
        f2.name = "other.xlsx"

        files = [f1, f2]

        filtered, skipped = fpo._filter_files_by_prefix(files, ctx)

        assert len(filtered) == 1
        assert skipped == 1

    def test_filter_no_matches(self) -> None:
        """Test filtering with no matches."""
        ctx = create_mock_context()

        f1 = MagicMock()
        f1.name = "other1.xlsx"
        f2 = MagicMock()
        f2.name = "other2.xlsx"

        files = [f1, f2]

        filtered, skipped = fpo._filter_files_by_prefix(files, ctx)

        assert len(filtered) == 0
        assert skipped == 2


class TestReadExcelSheets:
    """Test suite for _read_excel_sheets function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.download_sharepoint_file"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.pd.ExcelFile")
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.pd.read_excel")
    def test_read_sheets_main_folder(
        self, mock_read: Any, mock_xls: Any, mock_dl: Any
    ) -> None:
        """Test reading sheets from main folder."""
        ctx = create_mock_context()
        file = MagicMock()
        file.name = "test.xlsx"

        stream = io.BytesIO()
        mock_dl.return_value = stream

        xls_obj = MagicMock()
        xls_obj.sheet_names = ["2024", "2023", "OtherSheet"]
        mock_xls.return_value = xls_obj

        df = create_test_df()
        mock_read.return_value = df

        success, df_result, count = fpo._read_excel_sheets(file, ctx, False)

        assert success is True
        assert isinstance(df_result, pd.DataFrame)
        assert count == 4
        assert "sheet_name" in df_result.columns

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.download_sharepoint_file"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.pd.ExcelFile")
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.pd.read_excel")
    def test_read_sheets_fpo_2025old(
        self, mock_read: Any, mock_xls: Any, mock_dl: Any
    ) -> None:
        """Test reading sheets from FPO_2025Old folder."""
        ctx = create_mock_context()
        file = MagicMock()
        file.name = "test.xlsx"

        stream = io.BytesIO()
        mock_dl.return_value = stream

        xls_obj = MagicMock()
        xls_obj.sheet_names = ["RAW DATA", "OtherSheet"]
        mock_xls.return_value = xls_obj

        df = create_test_df()
        mock_read.return_value = df

        success, df_result, _ = fpo._read_excel_sheets(file, ctx, True)

        assert success is True
        assert "sheet_name" in df_result.columns
        assert (df_result["sheet_name"] == "2025").all()

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.download_sharepoint_file"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.pd.ExcelFile")
    def test_read_sheets_no_matching(
        self, mock_xls: Any, mock_dl: Any
    ) -> None:
        """Test no matching sheets found."""
        ctx = create_mock_context()
        file = MagicMock()
        file.name = "test.xlsx"

        stream = io.BytesIO()
        mock_dl.return_value = stream

        xls_obj = MagicMock()
        xls_obj.sheet_names = ["OtherSheet"]
        mock_xls.return_value = xls_obj

        success, _, count = fpo._read_excel_sheets(file, ctx, False)

        assert success is False
        assert count == 0

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.download_sharepoint_file"
    )
    def test_read_sheets_file_not_found(self, mock_dl: Any) -> None:
        """Test FileNotFoundError."""
        ctx = create_mock_context()
        file = MagicMock()
        file.name = "test.xlsx"

        mock_dl.side_effect = FileNotFoundError("Not found")

        success, _, count = fpo._read_excel_sheets(file, ctx, False)

        assert success is False
        assert count == 0


class TestReorderMetadataColumns:
    """Test suite for _reorder_metadata_columns function."""

    def test_reorder(self) -> None:
        """Test column reordering."""
        df = pd.DataFrame(
            {
                "col1": [1, 2],
                "file_name": ["f1", "f2"],
                "col2": [3, 4],
                "sheet_name": ["s1", "s2"],
                "created_timestamp": ["t1", "t2"],
            }
        )

        result = fpo._reorder_metadata_columns(df)

        # Metadata columns should be at the end
        assert result.columns[-3] == "file_name"
        assert result.columns[-2] == "sheet_name"
        assert result.columns[-1] == "created_timestamp"


class TestUploadToS3:
    """Test suite for _upload_to_s3 function."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_history.generate_s3_path")
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.upload_to_s3")
    def test_upload_success(self, mock_upload: Any, mock_path: Any) -> None:
        """Test successful upload."""
        ctx = create_mock_context()
        s3 = MagicMock()
        df = create_test_df()

        mock_path.return_value = "test/path.csv"

        result = fpo._upload_to_s3(s3, df, "file.xlsx", "2024-01-01", ctx)

        assert result is True
        mock_upload.assert_called_once()

    @patch("sharkninja.apac_supply_chain.assets.fpo_history.generate_s3_path")
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.upload_to_s3")
    def test_upload_runtime_error(
        self, mock_upload: Any, mock_path: Any
    ) -> None:
        """Test RuntimeError in upload."""
        ctx = create_mock_context()
        s3 = MagicMock()
        df = create_test_df()

        mock_path.return_value = "test/path.csv"
        mock_upload.side_effect = RuntimeError("Upload error")

        result = fpo._upload_to_s3(s3, df, "file.xlsx", "2024-01-01", ctx)

        assert result is False


class TestProcessFile:
    """Test suite for _process_file function."""

    def test_process_invalid_extension(self) -> None:
        """Test invalid file extension."""
        ctx = create_mock_context()
        file = MagicMock()
        file.name = "file.txt"
        s3 = MagicMock()

        result = fpo._process_file(file, s3, "2024-01-01", ctx)

        assert result is False

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._read_excel_sheets"
    )
    def test_process_failed_read(self, mock_read: Any) -> None:
        """Test failed read."""
        ctx = create_mock_context()
        file = MagicMock()
        file.name = "file.xlsx"
        s3 = MagicMock()

        mock_read.return_value = (False, pd.DataFrame(), 0)

        result = fpo._process_file(file, s3, "2024-01-01", ctx)

        assert result is False

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._read_excel_sheets"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.clean_dataframe")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._align_columns_with_schema"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._reorder_metadata_columns"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_history._upload_to_s3")
    def test_process_success(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        mock_upload: Any,
        mock_reorder: Any,
        mock_align: Any,
        mock_clean: Any,
        mock_read: Any,
    ) -> None:
        """Test successful processing."""
        ctx = create_mock_context()
        file = MagicMock()
        file.name = "file.xlsx"
        s3 = MagicMock()

        df = create_test_df()
        mock_read.return_value = (True, df, 2)
        mock_clean.return_value = df
        mock_align.return_value = df
        mock_reorder.return_value = df
        mock_upload.return_value = True

        result = fpo._process_file(file, s3, "2024-01-01", ctx)

        assert result is True

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._read_excel_sheets"
    )
    def test_process_runtime_error(self, mock_read: Any) -> None:
        """Test RuntimeError during processing."""
        ctx = create_mock_context()
        file = MagicMock()
        file.name = "file.xlsx"
        s3 = MagicMock()

        mock_read.side_effect = RuntimeError("Processing error")

        result = fpo._process_file(file, s3, "2024-01-01", ctx)

        assert result is False


class TestProcessFiles:
    """Test suite for _process_files function."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_history._process_file")
    def test_process_all_success(self, mock_proc: Any) -> None:
        """Test all files success."""
        ctx = create_mock_context()
        s3 = MagicMock()
        files = [MagicMock(), MagicMock()]

        mock_proc.return_value = True

        processed, skipped = fpo._process_files(
            files, s3, "2024-01-01", ctx, False
        )

        assert processed == 2
        assert skipped == 0

    @patch("sharkninja.apac_supply_chain.assets.fpo_history._process_file")
    def test_process_mixed_results(self, mock_proc: Any) -> None:
        """Test mixed success/failure."""
        ctx = create_mock_context()
        s3 = MagicMock()
        files = [MagicMock(), MagicMock(), MagicMock()]

        mock_proc.side_effect = [True, False, True]

        processed, skipped = fpo._process_files(
            files, s3, "2024-01-01", ctx, False
        )

        assert processed == 2
        assert skipped == 1


class TestSetupSnowflakeResources:
    """Test suite for _setup_snowflake_resources function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.create_stage_in_snowflake"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.create_file_formats"
    )
    def test_setup_success(self, _mock_fmt: Any, mock_stage: Any) -> None:
        """Test successful setup."""
        ctx = create_mock_context()
        stage = MagicMock()
        fmt = MagicMock()

        result = fpo._setup_snowflake_resources(stage, fmt, ctx)

        assert result is True
        mock_stage.assert_called_once_with(stage)

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.create_stage_in_snowflake"
    )
    def test_setup_database_error(self, mock_stage: Any) -> None:
        """Test DatabaseError."""
        ctx = create_mock_context()
        stage = MagicMock()
        fmt = MagicMock()

        mock_stage.side_effect = DatabaseError("DB error")

        result = fpo._setup_snowflake_resources(stage, fmt, ctx)

        assert result is False


class TestBuildTableParams:
    """Test suite for _build_table_params function."""

    def test_build_params(self) -> None:
        """Test building table params."""
        ctx = create_mock_context()
        conn = MagicMock()

        with patch(
            "sharkninja.apac_supply_chain.assets.fpo_history.TableParams"
        ):
            result = fpo._build_table_params("2024-01-01", ctx, conn)

            assert result is not None


class TestLoadToSnowflake:
    """Test suite for _load_to_snowflake function."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.create_table_from_all_file"
    )
    def test_load_success(self, _mock_create: Any) -> None:
        """Test successful load."""
        ctx = create_mock_context()
        params = MagicMock()
        s3 = MagicMock()

        result = fpo._load_to_snowflake(params, s3, ctx)

        assert result is True

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.create_table_from_all_file"
    )
    def test_load_runtime_error(self, mock_create: Any) -> None:
        """Test RuntimeError."""
        ctx = create_mock_context()
        params = MagicMock()
        s3 = MagicMock()

        mock_create.side_effect = RuntimeError("Load error")

        result = fpo._load_to_snowflake(params, s3, ctx)

        assert result is False


class TestFpoSharepointToS3Asset:
    """Test suite for fpo_sharepoint_to_s3 asset."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_history.load_dotenv")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._get_sharepoint_folder"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._get_files_from_folder"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._filter_files_by_prefix"
    )
    @patch("sharkninja.apac_supply_chain.assets.fpo_history._process_files")
    def test_sharepoint_to_s3(
        self,
        mock_proc: Any,
        mock_filt: Any,
        mock_files: Any,
        mock_fold: Any,
        _mock_env: Any,
    ) -> None:
        """Test SharePoint to S3 asset."""
        ctx = build_asset_context()
        s3 = MagicMock()

        folder = MagicMock()
        mock_fold.return_value = folder

        file = MagicMock()
        mock_files.return_value = [file]

        mock_filt.return_value = ([file], 0)
        mock_proc.return_value = (1, 0)

        fpo.fpo_sharepoint_to_s3(ctx, s3)

        # Should be called twice - once for main, once for FPO_2025Old
        assert mock_fold.call_count == 2

    @patch("sharkninja.apac_supply_chain.assets.fpo_history.load_dotenv")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._get_sharepoint_folder"
    )
    def test_sharepoint_to_s3_value_error(
        self, mock_fold: Any, _mock_env: Any
    ) -> None:
        """Test ValueError."""
        ctx = build_asset_context()
        s3 = MagicMock()

        mock_fold.side_effect = ValueError("Folder error")

        with pytest.raises(ValueError):
            fpo.fpo_sharepoint_to_s3(ctx, s3)


class TestFpoS3ToSnowflakeAsset:
    """Test suite for fpo_s3_to_snowflake asset."""

    @patch("sharkninja.apac_supply_chain.assets.fpo_history.load_dotenv")
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.get_logger")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.set_database_and_schema"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.log_current_db_info"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._setup_snowflake_resources"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._build_table_params"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._load_to_snowflake"
    )
    def test_s3_to_snowflake_success(
        self,
        mock_load: Any,
        mock_params: Any,
        mock_setup: Any,
        _mock_log: Any,
        _mock_db: Any,
        _mock_logger: Any,
        _mock_env: Any,
    ) -> None:
        """Test successful S3 to Snowflake."""
        ctx = build_asset_context()
        s3 = MagicMock()
        sf = MagicMock()
        conn = MagicMock()

        conn_mgr = sf.get_connection.return_value
        conn_mgr.__enter__.return_value = conn

        mock_setup.return_value = True
        params_obj = MagicMock()
        mock_params.return_value = params_obj
        mock_load.return_value = True

        fpo.fpo_s3_to_snowflake(ctx, s3, sf)

        mock_setup.assert_called_once()
        mock_load.assert_called_once()

    @patch("sharkninja.apac_supply_chain.assets.fpo_history.load_dotenv")
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.get_logger")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.set_database_and_schema"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.log_current_db_info"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._setup_snowflake_resources"
    )
    def test_s3_to_snowflake_setup_failed(
        self,
        mock_setup: Any,
        _mock_log: Any,
        _mock_db: Any,
        _mock_logger: Any,
        _mock_env: Any,
    ) -> None:
        """Test setup failure."""
        ctx = build_asset_context()
        s3 = MagicMock()
        sf = MagicMock()
        conn = MagicMock()

        conn_mgr = sf.get_connection.return_value
        conn_mgr.__enter__.return_value = conn

        mock_setup.return_value = False

        fpo.fpo_s3_to_snowflake(ctx, s3, sf)

        # Should return early
        mock_setup.assert_called_once()

    @patch("sharkninja.apac_supply_chain.assets.fpo_history.load_dotenv")
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.get_logger")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.set_database_and_schema"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.log_current_db_info"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._setup_snowflake_resources"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._build_table_params"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._load_to_snowflake"
    )
    def test_s3_to_snowflake_load_failed(
        self,
        mock_load: Any,
        mock_params: Any,
        mock_setup: Any,
        _mock_log: Any,
        _mock_db: Any,
        _mock_logger: Any,
        _mock_env: Any,
    ) -> None:
        """Test load failure returns early."""
        ctx = build_asset_context()
        s3 = MagicMock()
        sf = MagicMock()
        conn = MagicMock()

        conn_mgr = sf.get_connection.return_value
        conn_mgr.__enter__.return_value = conn

        mock_setup.return_value = True
        params_obj = MagicMock()
        mock_params.return_value = params_obj
        mock_load.return_value = False

        fpo.fpo_s3_to_snowflake(ctx, s3, sf)

        # Should return early after load fails
        mock_load.assert_called_once()

    @patch("sharkninja.apac_supply_chain.assets.fpo_history.load_dotenv")
    @patch("sharkninja.apac_supply_chain.assets.fpo_history.get_logger")
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.set_database_and_schema"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history.log_current_db_info"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_history._setup_snowflake_resources"
    )
    def test_s3_to_snowflake_database_error(
        self,
        mock_setup: Any,
        _mock_log: Any,
        _mock_db: Any,
        _mock_logger: Any,
        _mock_env: Any,
    ) -> None:
        """Test DatabaseError."""
        ctx = build_asset_context()
        s3 = MagicMock()
        sf = MagicMock()
        conn = MagicMock()

        conn_mgr = sf.get_connection.return_value
        conn_mgr.__enter__.return_value = conn

        mock_setup.side_effect = DatabaseError("DB error")

        with pytest.raises(DatabaseError):
            fpo.fpo_s3_to_snowflake(ctx, s3, sf)
