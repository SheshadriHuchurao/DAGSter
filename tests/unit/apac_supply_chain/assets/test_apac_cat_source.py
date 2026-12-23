# pylint: disable=redefined-outer-name, unused-argument
"""
Unit tests for apac_cat_source.py module.

Achieves 100% code coverage for all functions and classes.
"""

import datetime
import io
from pathlib import PurePosixPath
from unittest.mock import MagicMock, Mock, patch

import pandas as pd
import pytest
from dagster_aws.s3 import S3Resource
from snowflake.connector.errors import DatabaseError

from dagster import AssetExecutionContext, build_asset_context
from sharkninja.apac_supply_chain.assets.apac_cat_source import (
    CatFileDef,
    _convert_to_csv_bytes_cat,
    _load_category_to_snowflake_cat,
    _process_category_files_cat,
    _process_single_cat_file_cat,
    _read_action_log_sheet_cat,
    _setup_snowflake_stage_and_formats_cat,
    _upload_cat_file_to_s3_cat,
    _validate_action_log_sheet_exists_cat,
    _validate_file_prefix_cat,
    cat_s3_to_snowflake,
    cat_sharepoint_to_s3,
    get_current_date_folder_cat,
)


@pytest.fixture
def mock_context() -> Mock:
    """Create mock AssetExecutionContext."""
    context = Mock(spec=AssetExecutionContext)
    context.log = Mock()
    context.log.info = Mock()
    context.log.debug = Mock()
    context.log.warning = Mock()
    context.log.error = Mock()
    return context


@pytest.fixture
def mock_s3_resource() -> Mock:
    """Create mock S3Resource."""
    return Mock(spec=S3Resource)


@pytest.fixture
def sample_dataframe() -> pd.DataFrame:
    """Create sample DataFrame for testing."""
    return pd.DataFrame(
        {"col1": [1, 2], "col2": ["a", "b"], "col3": [3.0, 4.0]}
    )


def test_get_current_date_folder_cat() -> None:
    """Test current date folder generation."""
    result = get_current_date_folder_cat()
    expected = datetime.date.today().strftime("%Y-%m-%d")
    assert result == expected
    assert isinstance(result, str)
    assert len(result) == 10


def test_cat_file_def_init() -> None:
    """Test CatFileDef initialization."""
    path = PurePosixPath("test/path/file.csv")
    file_def = CatFileDef(path)
    assert file_def.path == path
    assert file_def.extension == "csv"


def test_cat_file_def_s3_path(capsys: pytest.CaptureFixture) -> None:
    """Test CatFileDef s3_path_apac method."""
    path = PurePosixPath("test/path")
    file_def = CatFileDef(path)
    file_def.s3_path_apac()
    captured = capsys.readouterr()
    assert "This is S3 Path for cat source" in captured.out


def test_validate_file_prefix_cat_valid(mock_context: Mock) -> None:
    """Test file prefix validation with valid prefix."""
    mock_file = Mock()
    mock_file.name = "CAT_report_file.xlsx"

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "CAT_REPORT_FILE_PREFIX",
        "CAT_",
    ):
        result = _validate_file_prefix_cat(mock_file, mock_context)
        assert result is True
        mock_context.log.debug.assert_not_called()


def test_validate_file_prefix_cat_invalid(mock_context: Mock) -> None:
    """Test file prefix validation with invalid prefix."""
    mock_file = Mock()
    mock_file.name = "INVALID_file.xlsx"

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "CAT_REPORT_FILE_PREFIX",
        "CAT_",
    ):
        result = _validate_file_prefix_cat(mock_file, mock_context)
        assert result is False
        mock_context.log.debug.assert_called_once()


def test_validate_action_log_sheet_exists_cat_true(
    mock_context: Mock,
) -> None:
    """Test Action Log sheet validation when exists."""
    mock_xls = Mock()
    mock_xls.sheet_names = ["Action Log", "Other Sheet"]

    result = _validate_action_log_sheet_exists_cat(
        mock_xls, "test.xlsx", mock_context
    )
    assert result is True
    mock_context.log.warning.assert_not_called()


def test_validate_action_log_sheet_exists_cat_false(
    mock_context: Mock,
) -> None:
    """Test Action Log sheet validation when missing."""
    mock_xls = Mock()
    mock_xls.sheet_names = ["Other Sheet"]

    result = _validate_action_log_sheet_exists_cat(
        mock_xls, "test.xlsx", mock_context
    )
    assert result is False
    mock_context.log.warning.assert_called_once()


def test_read_action_log_sheet_cat() -> None:
    """Test reading Action Log sheet."""
    mock_xls = Mock()
    expected_df = pd.DataFrame({"col1": [1, 2]})

    with patch("pandas.read_excel", return_value=expected_df):
        result = _read_action_log_sheet_cat(mock_xls)
        pd.testing.assert_frame_equal(result, expected_df)


def test_convert_to_csv_bytes_cat(sample_dataframe: pd.DataFrame) -> None:
    """Test DataFrame to CSV bytes conversion."""
    result = _convert_to_csv_bytes_cat(sample_dataframe)
    assert isinstance(result, io.BytesIO)
    result.seek(0)
    content = result.read().decode()
    assert "col1,col2,col3" in content
    assert "1,a,3.0" in content


def test_upload_cat_file_to_s3_cat_success(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test successful S3 upload."""
    csv_bytes = io.BytesIO(b"test,data")
    s3_path = "test/path/file.csv"

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source.upload_to_s3"
    ):
        result = _upload_cat_file_to_s3_cat(
            mock_s3_resource,
            s3_path,
            csv_bytes,
            "test.xlsx",
            mock_context,
        )
        assert result is True
        mock_context.log.info.assert_called()


def test_upload_cat_file_to_s3_cat_failure(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test failed S3 upload."""
    csv_bytes = io.BytesIO(b"test,data")
    s3_path = "test/path/file.csv"

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source.upload_to_s3",
        side_effect=RuntimeError("Upload failed"),
    ):
        result = _upload_cat_file_to_s3_cat(
            mock_s3_resource,
            s3_path,
            csv_bytes,
            "test.xlsx",
            mock_context,
        )
        assert result is False
        mock_context.log.error.assert_called()


def test_process_single_cat_file_cat_prefix_fail(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test single file processing with prefix validation failure."""
    mock_file = Mock()
    mock_file.name = "INVALID_file.xlsx"

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_validate_file_prefix_cat",
        return_value=False,
    ):
        result = _process_single_cat_file_cat(
            mock_file, "category", mock_s3_resource, "2024-01-01", mock_context
        )
        assert result is False


def test_process_single_cat_file_cat_no_action_log(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test single file processing when Action Log sheet missing."""
    mock_file = Mock()
    mock_file.name = "CAT_file.xlsx"
    mock_xls = Mock()
    mock_xls.sheet_names = ["Other"]

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_validate_file_prefix_cat",
        return_value=True,
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "download_sharepoint_file"
    ), patch(
        "pandas.ExcelFile", return_value=mock_xls
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_validate_action_log_sheet_exists_cat",
        return_value=False,
    ):
        result = _process_single_cat_file_cat(
            mock_file, "category", mock_s3_resource, "2024-01-01", mock_context
        )
        assert result is False


def test_process_single_cat_file_cat_success(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test successful single file processing."""
    mock_file = Mock()
    mock_file.name = "CAT_file.xlsx"
    mock_df = pd.DataFrame({"col1": [1, 2]})

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_validate_file_prefix_cat",
        return_value=True,
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "download_sharepoint_file"
    ), patch(
        "pandas.ExcelFile"
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_validate_action_log_sheet_exists_cat",
        return_value=True,
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_read_action_log_sheet_cat",
        return_value=mock_df,
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source.clean_dataframe",
        return_value=mock_df,
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source.generate_s3_path",
        return_value="s3/path",
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_upload_cat_file_to_s3_cat",
        return_value=True,
    ):
        result = _process_single_cat_file_cat(
            mock_file, "category", mock_s3_resource, "2024-01-01", mock_context
        )
        assert result is True


def test_process_single_cat_file_cat_file_not_found(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test single file processing with FileNotFoundError."""
    mock_file = Mock()
    mock_file.name = "CAT_file.xlsx"

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_validate_file_prefix_cat",
        side_effect=FileNotFoundError("File not found"),
    ):
        result = _process_single_cat_file_cat(
            mock_file, "category", mock_s3_resource, "2024-01-01", mock_context
        )
        assert result is False
        mock_context.log.error.assert_called()


def test_process_single_cat_file_cat_runtime_error(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test single file processing with RuntimeError."""
    mock_file = Mock()
    mock_file.name = "CAT_file.xlsx"

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_validate_file_prefix_cat",
        side_effect=RuntimeError("Runtime error"),
    ):
        result = _process_single_cat_file_cat(
            mock_file, "category", mock_s3_resource, "2024-01-01", mock_context
        )
        assert result is False
        mock_context.log.error.assert_called()


def test_process_category_files_cat_no_files(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test category processing with no files."""
    mock_category = Mock()
    mock_category.name = "Test Category"

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "get_sharepoint_files",
        return_value=[],
    ):
        processed, skipped = _process_category_files_cat(
            mock_category, mock_s3_resource, "2024-01-01", mock_context
        )
        assert processed == 0
        assert skipped == 0
        mock_context.log.warning.assert_called()


def test_process_category_files_cat_success(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test successful category processing."""
    mock_category = Mock()
    mock_category.name = "Test Category"
    mock_files = [Mock(), Mock()]

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "get_sharepoint_files",
        return_value=mock_files,
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "_process_single_cat_file_cat",
        side_effect=[True, False],
    ):
        processed, skipped = _process_category_files_cat(
            mock_category, mock_s3_resource, "2024-01-01", mock_context
        )
        assert processed == 1
        assert skipped == 1


def test_process_category_files_cat_runtime_error(
    mock_s3_resource: Mock, mock_context: Mock
) -> None:
    """Test category processing with RuntimeError."""
    mock_category = Mock()
    mock_category.name = "Test Category"

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "get_sharepoint_files",
        side_effect=RuntimeError("Error"),
    ):
        processed, skipped = _process_category_files_cat(
            mock_category, mock_s3_resource, "2024-01-01", mock_context
        )
        assert processed == 0
        assert skipped == 0
        mock_context.log.error.assert_called()


@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "_process_category_files_cat"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "get_cat_sharepoint_helper"
)
@patch("sharkninja.apac_supply_chain.assets.apac_cat_source.load_dotenv")
def test_cat_sharepoint_to_s3(
    _mock_load_dotenv: Mock,
    mock_helper_func: Mock,
    mock_process_func: Mock,
) -> None:
    """Test CAT SharePoint to S3 asset."""
    ctx_cat = build_asset_context()
    s3_cat = MagicMock()

    mock_helper = Mock()
    mock_category1 = Mock()
    mock_category1.name = "Category1"
    mock_category2 = Mock()
    mock_category2.name = "Category2"
    mock_helper.category_folders = [mock_category1, mock_category2]

    mock_helper_func.return_value = mock_helper
    mock_process_func.side_effect = [(2, 1), (3, 0)]

    cat_sharepoint_to_s3(ctx_cat, s3_cat)
    mock_helper_func.assert_called_once()
    assert mock_process_func.call_count == 2


def test_setup_snowflake_stage_and_formats_cat_success(
    mock_context: Mock,
) -> None:
    """Test successful Snowflake stage and formats setup."""
    mock_stage = Mock()
    mock_format = Mock()

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "create_stage_in_snowflake"
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "create_file_formats"
    ):
        result = _setup_snowflake_stage_and_formats_cat(
            mock_stage, mock_format, mock_context
        )
        assert result is True
        assert mock_context.log.info.call_count >= 2


def test_setup_snowflake_stage_and_formats_cat_db_error(
    mock_context: Mock,
) -> None:
    """Test Snowflake setup with DatabaseError."""
    mock_stage = Mock()
    mock_format = Mock()

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "create_stage_in_snowflake",
        side_effect=DatabaseError("DB Error"),
    ):
        result = _setup_snowflake_stage_and_formats_cat(
            mock_stage, mock_format, mock_context
        )
        assert result is False
        mock_context.log.error.assert_called()


def test_setup_snowflake_stage_and_formats_cat_runtime_error(
    mock_context: Mock,
) -> None:
    """Test Snowflake setup with RuntimeError."""
    mock_stage = Mock()
    mock_format = Mock()

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "create_stage_in_snowflake",
        side_effect=RuntimeError("Runtime Error"),
    ):
        result = _setup_snowflake_stage_and_formats_cat(
            mock_stage, mock_format, mock_context
        )
        assert result is False
        mock_context.log.error.assert_called()


def test_load_category_to_snowflake_cat_success(
    mock_context: Mock, mock_s3_resource: Mock
) -> None:
    """Test successful category load to Snowflake."""
    mock_connection = Mock()

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source.sanitize_name",
        return_value="sanitized_name",
    ), patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source."
        "create_table_from_all_file"
    ):
        _load_category_to_snowflake_cat(
            "Test Category",
            "2024-01-01",
            mock_connection,
            mock_s3_resource,
            mock_context,
        )
        assert mock_context.log.info.call_count >= 2


def test_load_category_to_snowflake_cat_file_not_found(
    mock_context: Mock, mock_s3_resource: Mock
) -> None:
    """Test category load with FileNotFoundError."""
    mock_connection = Mock()

    with patch(
        "sharkninja.apac_supply_chain.assets.apac_cat_source.sanitize_name",
        side_effect=FileNotFoundError("File not found"),
    ):
        _load_category_to_snowflake_cat(
            "Test Category",
            "2024-01-01",
            mock_connection,
            mock_s3_resource,
            mock_context,
        )
        mock_context.log.error.assert_called()


@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "_load_category_to_snowflake_cat"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "_setup_snowflake_stage_and_formats_cat"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "log_current_db_info"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "set_database_and_schema"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "get_cat_sharepoint_helper"
)
@patch("sharkninja.apac_supply_chain.assets.apac_cat_source.get_logger")
@patch("sharkninja.apac_supply_chain.assets.apac_cat_source.load_dotenv")
def test_cat_s3_to_snowflake(
    _mock_load_dotenv: Mock,
    _mock_logger: Mock,
    mock_helper_func: Mock,
    _mock_set_db: Mock,
    _mock_log_db: Mock,
    mock_setup: Mock,
    mock_load: Mock,
) -> None:
    """Test CAT S3 to Snowflake asset."""
    ctx_cat = build_asset_context()
    s3_cat = MagicMock()
    snowflake_cat = MagicMock()
    mock_connection = MagicMock()
    snowflake_cat.get_connection.return_value.__enter__.return_value = (
        mock_connection
    )

    mock_helper = Mock()
    mock_category = Mock()
    mock_category.name = "TestCategory"
    mock_helper.category_folders = [mock_category]

    mock_helper_func.return_value = mock_helper
    mock_setup.return_value = True

    cat_s3_to_snowflake(ctx_cat, s3_cat, snowflake_cat)
    mock_helper_func.assert_called_once()
    mock_setup.assert_called_once()
    mock_load.assert_called_once()


@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "_setup_snowflake_stage_and_formats_cat"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "log_current_db_info"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "set_database_and_schema"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "get_cat_sharepoint_helper"
)
@patch("sharkninja.apac_supply_chain.assets.apac_cat_source.get_logger")
@patch("sharkninja.apac_supply_chain.assets.apac_cat_source.load_dotenv")
def test_cat_s3_to_snowflake_setup_failure(
    _mock_load_dotenv: Mock,
    _mock_logger: Mock,
    mock_helper_func: Mock,
    _mock_set_db: Mock,
    _mock_log_db: Mock,
    mock_setup: Mock,
) -> None:
    """Test CAT S3 to Snowflake with setup failure."""
    ctx_cat = build_asset_context()
    s3_cat = MagicMock()
    snowflake_cat = MagicMock()
    mock_connection = MagicMock()
    snowflake_cat.get_connection.return_value.__enter__.return_value = (
        mock_connection
    )

    mock_helper = Mock()
    mock_helper.category_folders = []

    mock_helper_func.return_value = mock_helper
    mock_setup.return_value = False

    cat_s3_to_snowflake(ctx_cat, s3_cat, snowflake_cat)
    mock_setup.assert_called_once()


@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "log_current_db_info"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "set_database_and_schema"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "get_cat_sharepoint_helper"
)
@patch("sharkninja.apac_supply_chain.assets.apac_cat_source.get_logger")
@patch("sharkninja.apac_supply_chain.assets.apac_cat_source.load_dotenv")
def test_cat_s3_to_snowflake_database_error(
    _mock_load_dotenv: Mock,
    _mock_logger: Mock,
    mock_helper_func: Mock,
    _mock_set_db: Mock,
    _mock_log_db: Mock,
) -> None:
    """Test CAT S3 to Snowflake with DatabaseError."""
    ctx_cat = build_asset_context()
    s3_cat = MagicMock()
    snowflake_cat = MagicMock()
    mock_connection = MagicMock()
    snowflake_cat.get_connection.return_value.__enter__.return_value = (
        mock_connection
    )

    mock_helper_func.side_effect = DatabaseError("DB Error")

    with pytest.raises(DatabaseError):
        cat_s3_to_snowflake(ctx_cat, s3_cat, snowflake_cat)


@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "log_current_db_info"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "set_database_and_schema"
)
@patch(
    "sharkninja.apac_supply_chain.assets.apac_cat_source."
    "get_cat_sharepoint_helper"
)
@patch("sharkninja.apac_supply_chain.assets.apac_cat_source.get_logger")
@patch("sharkninja.apac_supply_chain.assets.apac_cat_source.load_dotenv")
def test_cat_s3_to_snowflake_runtime_error(
    _mock_load_dotenv: Mock,
    _mock_logger: Mock,
    mock_helper_func: Mock,
    _mock_set_db: Mock,
    _mock_log_db: Mock,
) -> None:
    """Test CAT S3 to Snowflake with RuntimeError."""
    ctx_cat = build_asset_context()
    s3_cat = MagicMock()
    snowflake_cat = MagicMock()
    mock_connection = MagicMock()
    snowflake_cat.get_connection.return_value.__enter__.return_value = (
        mock_connection
    )

    mock_helper_func.side_effect = RuntimeError("Runtime Error")

    with pytest.raises(RuntimeError):
        cat_s3_to_snowflake(ctx_cat, s3_cat, snowflake_cat)
