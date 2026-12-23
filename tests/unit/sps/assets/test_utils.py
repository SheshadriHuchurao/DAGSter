"""This module contains unit tests for the utility
functions in the sharkninja.sps.assets.utils module."""

# pylint: disable=redefined-outer-name

from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError

from dagster import DagsterRunStatus, SkipReason
from dagster._core.storage.dagster_run import RunsFilter
from sharkninja.sps.assets.utils import (
    _check_s3_file_exists,
    _connect_to_sftp,
    _copy_into_snowflake_with_filename_and_date,
    _create_snowflake_stage,
    _create_table_if_not_exists,
    _delete_rogue_files_from_s3,
    _filter_filenames,
    _get_sftp_files,
    _get_table_column_count,
    _skip_if_currently_running,
    _transfer_sftp_file_to_s3,
)


@pytest.fixture
def mock_context():
    """Fixture to create a mock context for testing."""
    ctx = MagicMock()
    ctx.log = MagicMock()
    return ctx


def test__connect_to_sftp_success(mock_context):
    """Unit test for test  connect to sftp success."""
    mock_sftp_client = MagicMock()
    mock_context.resources.sps_sftp.get_client.return_value = mock_sftp_client

    result = _connect_to_sftp(mock_context)

    assert result == mock_sftp_client
    mock_context.log.info.assert_called_once_with(
        "Connecting to SPS SFTP server..."
    )


def test__connect_to_sftp_failure(mock_context):
    """Unit test for test  connect to sftp failure."""
    mock_context.resources.sps_sftp.get_client.side_effect = Exception(
        "Connection failed"
    )

    with pytest.raises(Exception, match="Connection failed"):
        _connect_to_sftp(mock_context)

    mock_context.log.info.assert_called_once_with(
        "Connecting to SPS SFTP server..."
    )
    assert mock_context.log.error.call_count == 1
    assert (
        "Failed to connect to SPS SFTP server"
        in mock_context.log.error.call_args[0][0]
    )


def test__get_sftp_files_with_filtering(mock_context):
    """Unit test for test  get sftp files with filtering."""
    sftp_client = MagicMock()
    sftp_client.listdir.return_value = [
        "DicksSportingGoods_ITEM_20240801.csv.gz",
        "TargetUSA_ACTIVITY_20240801.csv.gz",
        "Unmatched_VENDOR_20240801.csv.gz",
    ]

    files = _get_sftp_files(
        mock_context, sftp_client, folder="mock-folder", filter_retailers=True
    )

    assert files == [
        "DicksSportingGoods_ITEM_20240801.csv.gz",
        "TargetUSA_ACTIVITY_20240801.csv.gz",
    ]
    mock_context.log.info.assert_any_call(
        "Retrieving files from SPS SFTP server..."
    )
    mock_context.log.info.assert_any_call(
        "Retrieved 2 files after filtering by retailers."
    )


def test__get_sftp_files_without_filtering(mock_context):
    """Unit test for test  get sftp files without filtering."""
    sftp_client = MagicMock()
    sftp_client.listdir.return_value = [
        "TargetUSA_ACTIVITY_20240801.csv.gz",
        "RandomFile.csv.gz",
    ]

    files = _get_sftp_files(
        mock_context, sftp_client, folder="mock-folder", filter_retailers=False
    )

    assert files == ["TargetUSA_ACTIVITY_20240801.csv.gz", "RandomFile.csv.gz"]
    mock_context.log.info.assert_any_call(
        "Retrieving files from SPS SFTP server..."
    )
    # Check that the filtering message was not logged
    for call in mock_context.log.info.call_args_list:
        assert "after filtering by retailers" not in call[0][0]


def test__get_sftp_files_listdir_error(mock_context):
    """Unit test for test  get sftp files listdir error."""
    sftp_client = MagicMock()
    sftp_client.listdir.side_effect = Exception("SFTP listdir failed")

    with pytest.raises(Exception, match="SFTP listdir failed"):
        _get_sftp_files(mock_context, sftp_client, folder="bad-folder")

    mock_context.log.info.assert_called_once_with(
        "Retrieving files from SPS SFTP server..."
    )
    mock_context.log.error.assert_called_once()
    assert (
        "Error listing SFTP directory"
        in mock_context.log.error.call_args[0][0]
    )


def test__filter_filenames_basic(mock_context):
    """Unit test for test  filter filenames basic."""
    files = [
        "Walmart_ITEM_20240801.csv.gz",
        "Target_ITEM_EXTENDED_20240801.csv.gz",
        "Walmart_ITEM_MANIFEST_20240801.csv.gz",
        "Target_ACTIVITY_20240801.csv.gz",
    ]
    result = _filter_filenames(
        mock_context, files, file_type="ITEM", extended=False
    )

    assert result == ["Walmart_ITEM_20240801.csv.gz"]
    mock_context.log.info.assert_any_call(
        "Filtering files for file type 'ITEM' with extended=False..."
    )
    mock_context.log.info.assert_any_call(
        "Files remaining after filtering: 1."
    )


def test__filter_filenames_extended_true(mock_context):
    """Unit test for test  filter filenames extended true."""
    files = [
        "Target_ITEM_EXTENDED_20240801.csv.gz",
        "Walmart_ITEM_20240801.csv.gz",
        "Walmart_ITEM_EXTENDED_20240801.csv.gz",
    ]
    result = _filter_filenames(
        mock_context, files, file_type="ITEM", extended=True
    )

    assert result == [
        "Target_ITEM_EXTENDED_20240801.csv.gz",
        "Walmart_ITEM_EXTENDED_20240801.csv.gz",
    ]
    mock_context.log.info.assert_any_call(
        "Files remaining after filtering: 2."
    )


def test__filter_filenames_with_retailer(mock_context):
    """Unit test for test  filter filenames with retailer."""
    files = [
        "Walmart_ITEM_20240801.csv.gz",
        "Target_ITEM_20240801.csv.gz",
        "Walmart_ITEM_EXTENDED_20240801.csv.gz",
    ]
    result = _filter_filenames(
        mock_context,
        files,
        file_type="ITEM",
        extended=False,
        retailer="Walmart",
    )

    assert result == ["Walmart_ITEM_20240801.csv.gz"]
    mock_context.log.info.assert_any_call(
        "Files remaining after filtering: 1."
    )


def test__filter_filenames_excludes_manifest(mock_context):
    """Unit test for test  filter filenames excludes manifest."""
    files = [
        "Walmart_ITEM_MANIFEST_20240801.csv.gz",
        "Walmart_ITEM_EXTENDED_20240801.csv.gz",
        "Walmart_ITEM_20240801.csv.gz",
    ]
    result = _filter_filenames(
        mock_context, files, file_type="ITEM", extended=False
    )

    assert "Walmart_ITEM_MANIFEST_20240801.csv.gz" not in result
    assert "Walmart_ITEM_20240801.csv.gz" in result
    assert result == ["Walmart_ITEM_20240801.csv.gz"]


def test__filter_filenames_case_insensitivity(mock_context):
    """Unit test for test  filter filenames case insensitivity."""
    files = [
        "walmart_item_20240801.csv.gz",
        "WALMART_ITEM_EXTENDED_20240801.CSV.GZ",
        "Target_Item_Manifest_20240801.csv.gz",
    ]
    result = _filter_filenames(
        mock_context,
        files,
        file_type="item",
        extended=True,
        retailer="WALMART",
    )

    assert result == ["WALMART_ITEM_EXTENDED_20240801.CSV.GZ"]
    mock_context.log.info.assert_any_call(
        "Files remaining after filtering: 1."
    )


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
@patch("sharkninja.sps.assets.utils._SFTP_FOLDER", "sftp-folder")
def test__transfer_sftp_file_to_s3_success(mock_context):
    """Unit test for test  transfer sftp file to s3 success."""
    # Arrange
    filename = "Target_ITEM_20240801.csv.gz"
    file_pos_type = "ITEM"

    mock_s3 = MagicMock()
    mock_context.resources.new_s3_resource = mock_s3

    # Simulate sftp_client.open returning a readable file-like object
    mock_file = MagicMock()
    sftp_client = MagicMock()
    sftp_client.open.return_value.__enter__.return_value = mock_file

    # Act
    _transfer_sftp_file_to_s3(
        context=mock_context,
        sftp_client=sftp_client,
        filename=filename,
        file_pos_type=file_pos_type,
        extended=False,
        s3_prefix="sps",
        retailer="Target",
    )

    # Assert SFTP open was called with expected path
    sftp_client.open.assert_called_once_with(
        "sftp-folder/Target_ITEM_20240801.csv.gz", "rb"
    )

    # Assert S3 upload was called with the right key
    mock_s3.upload_fileobj.assert_called_once_with(
        mock_file, "mock-bucket", "sps/ITEM/Target_ITEM_20240801.csv.gz"
    )

    # Check logging
    mock_context.log.info.assert_any_call(
        "Transferring file 'Target_ITEM_20240801.csv.gz' from SFTP to S3..."
    )
    mock_context.log.info.assert_any_call(
        "Uploaded to S3: s3://mock-bucket/sps/ITEM/Target_ITEM_20240801.csv.gz."
    )


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
@patch("sharkninja.sps.assets.utils._SFTP_FOLDER", "sftp-folder")
def test__transfer_sftp_file_to_s3_extended(mock_context):
    """Unit test for test  transfer sftp file to s3 extended."""
    mock_s3 = MagicMock()
    mock_context.resources.new_s3_resource = mock_s3

    sftp_client = MagicMock()
    mock_file = MagicMock()
    sftp_client.open.return_value.__enter__.return_value = mock_file

    _transfer_sftp_file_to_s3(
        context=mock_context,
        sftp_client=sftp_client,
        filename="Walmart_ITEM_EXTENDED_20240801.csv.gz",
        file_pos_type="ITEM",
        extended=True,
        s3_prefix="sps",
        retailer="Walmart",
    )

    mock_s3.upload_fileobj.assert_called_once_with(
        mock_file,
        "mock-bucket",
        "sps/ITEM_EXTENDED/Walmart/Walmart_ITEM_EXTENDED_20240801.csv.gz",
    )


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
@patch("sharkninja.sps.assets.utils._SFTP_FOLDER", "sftp-folder")
def test__transfer_sftp_file_to_s3_failure(mock_context):
    """Unit test for test  transfer sftp file to s3 failure."""
    filename = "BadFile.csv.gz"
    file_pos_type = "ITEM"
    mock_context.resources.new_s3_resource = MagicMock()

    sftp_client = MagicMock()
    sftp_client.open.side_effect = Exception("Connection error")

    with pytest.raises(Exception, match="Connection error"):
        _transfer_sftp_file_to_s3(
            context=mock_context,
            sftp_client=sftp_client,
            filename=filename,
            file_pos_type=file_pos_type,
        )

    mock_context.log.error.assert_called_once()
    assert "Failed to transfer file" in mock_context.log.error.call_args[0][0]


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
def test__check_s3_file_exists_true(mock_context):
    """Unit test for test  check s3 file exists true."""

    mock_s3 = MagicMock()
    mock_s3.get_object.return_value = {"Body": b"some data"}
    mock_context.resources.new_s3_resource = mock_s3

    result = _check_s3_file_exists(
        context=mock_context, filename="file.csv.gz", file_pos_type="ITEM"
    )

    assert result is True
    mock_s3.get_object.assert_called_once_with(
        Bucket="mock-bucket", Key="sps/ITEM/file.csv.gz"
    )
    mock_context.log.debug.assert_called_once()
    mock_context.log.info.assert_called_with(
        "File already exists in S3: s3://mock-bucket/sps/ITEM/file.csv.gz"
    )


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
def test__check_s3_file_exists_false(mock_context):
    """Unit test for test  check s3 file exists false."""

    error_response = {"Error": {"Code": "NoSuchKey"}}
    mock_s3 = MagicMock()
    mock_s3.get_object.side_effect = ClientError(error_response, "GetObject")
    mock_context.resources.new_s3_resource = mock_s3

    result = _check_s3_file_exists(
        context=mock_context,
        filename="missing_file.csv.gz",
        file_pos_type="ITEM",
    )

    assert result is False
    mock_context.log.info.assert_called_with(
        "File does not exist in S3: s3://mock-bucket/sps/ITEM/missing_file.csv.gz"
    )


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
def test__check_s3_file_exists_raises_other_exception(mock_context):
    """Unit test for test  check s3 file exists raises other exception."""

    mock_s3 = MagicMock()
    mock_s3.get_object.side_effect = Exception("Unexpected failure")
    mock_context.resources.new_s3_resource = mock_s3

    with pytest.raises(Exception, match="Unexpected failure"):
        _check_s3_file_exists(
            context=mock_context,
            filename="some_file.csv.gz",
            file_pos_type="ITEM",
        )

    mock_context.log.error.assert_called_once()
    assert (
        "Error checking for file in S3"
        in mock_context.log.error.call_args[0][0]
    )


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
def test__check_s3_file_exists_extended_key(mock_context):
    """Unit test for test  check s3 file exists extended key."""

    mock_s3 = MagicMock()
    mock_s3.get_object.return_value = {"Body": b"data"}
    mock_context.resources.new_s3_resource = mock_s3

    result = _check_s3_file_exists(
        context=mock_context,
        filename="file.csv.gz",
        file_pos_type="ITEM",
        extended=True,
        retailer="Target",
    )

    assert result is True
    mock_s3.get_object.assert_called_once_with(
        Bucket="mock-bucket", Key="sps/ITEM_EXTENDED/Target/file.csv.gz"
    )
    mock_context.log.info.assert_called_with(
        "File already exists in S3: s3://mock-bucket/sps/ITEM_EXTENDED/Target/file.csv.gz"
    )


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
def test__create_snowflake_stage_success(mock_context):
    """Unit test for test  create snowflake stage success."""

    # S3 client returns files
    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.return_value = {
        "Contents": [{"Key": "some_file.csv.gz"}]
    }
    mock_context.resources.new_s3_resource = mock_s3

    mock_cursor = MagicMock()

    result = _create_snowflake_stage(
        context=mock_context,
        cursor=mock_cursor,
        file_pos_type="ITEM",
        access_key="TEST_ACCESS_KEY",
        secret_key="TEST_SECRET_KEY",
        s3_bucket="mock-bucket",
    )

    assert result is True
    mock_cursor.execute.assert_called_once()
    sql = mock_cursor.execute.call_args[0][0]
    assert "CREATE STAGE IF NOT EXISTS MY_DB.sps.stg_ITEM" in sql
    assert "AWS_KEY_ID='TEST_ACCESS_KEY'" in sql
    assert "AWS_SECRET_KEY='TEST_SECRET_KEY'" in sql
    assert "s3://mock-bucket/sps/ITEM/" in sql
    mock_context.log.info.assert_any_call(
        "Stage path: s3://mock-bucket/sps/ITEM/"
    )


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
def test__create_snowflake_stage_no_files(mock_context):
    """Unit test for test  create snowflake stage no files."""

    # S3 client returns no files
    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.return_value = {"Contents": []}
    mock_context.resources.new_s3_resource = mock_s3

    mock_cursor = MagicMock()

    result = _create_snowflake_stage(
        context=mock_context,
        cursor=mock_cursor,
        file_pos_type="ITEM",
        access_key="TEST_ACCESS_KEY",
        secret_key="TEST_SECRET_KEY",
        s3_bucket="mock-bucket",
    )

    assert result is False
    mock_cursor.execute.assert_not_called()
    mock_context.log.info.assert_any_call(
        "No files found in S3 path: s3://mock-bucket/sps/ITEM"
    )


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
def test__create_snowflake_stage_extended(mock_context):
    """Unit test for test  create snowflake stage extended."""

    # S3 returns files in the extended path
    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.return_value = {
        "Contents": [{"Key": "extended_file.csv.gz"}]
    }
    mock_context.resources.new_s3_resource = mock_s3

    mock_cursor = MagicMock()

    result = _create_snowflake_stage(
        context=mock_context,
        cursor=mock_cursor,
        file_pos_type="ITEM",
        extended=True,
        retailer="Walmart",
        access_key="TEST_ACCESS_KEY",
        secret_key="TEST_SECRET_KEY",
        s3_bucket="mock-bucket",
    )

    assert result is True
    sql = mock_cursor.execute.call_args[0][0]
    assert (
        "CREATE STAGE IF NOT EXISTS MY_DB.sps.stg_ITEM_EXTENDED_Walmart" in sql
    )
    assert "s3://mock-bucket/sps/ITEM_EXTENDED/Walmart/" in sql
    assert "AWS_KEY_ID='TEST_ACCESS_KEY'" in sql
    assert "AWS_SECRET_KEY='TEST_SECRET_KEY'" in sql


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
def test__create_snowflake_stage_raises(mock_context):
    """Unit test for test  create snowflake stage raises."""

    mock_s3 = MagicMock()
    mock_s3.list_objects_v2.return_value = {
        "Contents": [{"Key": "some_file.csv.gz"}]
    }
    mock_context.resources.new_s3_resource = mock_s3

    mock_cursor = MagicMock()
    mock_cursor.execute.side_effect = Exception("Snowflake failure")

    with pytest.raises(Exception, match="Snowflake failure"):
        _create_snowflake_stage(
            context=mock_context,
            cursor=mock_cursor,
            file_pos_type="ITEM",
            access_key="TEST_ACCESS_KEY",
            secret_key="TEST_SECRET_KEY",
            s3_bucket="mock-bucket",
        )

    mock_context.log.error.assert_called_once()
    assert "Error Creating Stage" in mock_context.log.error.call_args[0][0]


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
def test__create_table_if_not_exists_success(mock_context):
    """Unit test for test  create table if not exists success."""

    mock_cursor = MagicMock()

    # Simulate header row returned from Snowflake
    mock_cursor.execute.return_value.fetchone.return_value = ["col1|col2|col3"]

    _create_table_if_not_exists(
        context=mock_context,
        cursor=mock_cursor,
        file_pos_type="ITEM",
        extended=False,
    )

    # Check that the header SELECT SQL was executed
    select_sql = mock_cursor.execute.call_args_list[0][0][0]
    assert "SELECT" in select_sql
    assert "FROM @MY_DB.sps.stg_ITEM" in select_sql

    # Check that the CREATE TABLE SQL was built correctly
    create_sql = mock_cursor.execute.call_args_list[1][0][0]
    assert "CREATE TABLE IF NOT EXISTS MY_DB.sps.ITEM" in create_sql
    assert "col1 STRING" in create_sql
    assert "col2 STRING" in create_sql
    assert "filename STRING" in create_sql
    assert "_loaded_at TIMESTAMP_LTZ" in create_sql

    # Check log messages
    mock_context.log.info.assert_any_call(
        "Creating table if not exists for ITEM..."
    )
    mock_context.log.info.assert_any_call(
        "Creating table if not exists: sps.ITEM"
    )


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
def test__create_table_if_not_exists_extended(mock_context):
    """Unit test for test  create table if not exists extended."""

    mock_cursor = MagicMock()
    mock_cursor.execute.return_value.fetchone.return_value = [
        "id|price|quantity"
    ]

    _create_table_if_not_exists(
        context=mock_context,
        cursor=mock_cursor,
        file_pos_type="SALES",
        extended=True,
        retailer="Walmart",
    )

    create_sql = mock_cursor.execute.call_args_list[1][0][0]
    assert (
        "CREATE TABLE IF NOT EXISTS MY_DB.sps.SALES_EXTENDED_Walmart"
        in create_sql
    )
    assert "id STRING" in create_sql
    assert "price STRING" in create_sql
    assert "quantity STRING" in create_sql

    mock_context.log.info.assert_any_call(
        "Creating table if not exists for SALES_EXTENDED_Walmart..."
    )
    mock_context.log.info.assert_any_call(
        "Creating table if not exists: sps.SALES_EXTENDED_Walmart"
    )


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
def test__create_table_if_not_exists_no_header(mock_context):
    """Unit test for test  create table if not exists no header."""

    mock_cursor = MagicMock()
    # Simulate no header returned
    mock_cursor.execute.return_value.fetchone.return_value = [None]

    with pytest.raises(Exception, match="No header found"):
        _create_table_if_not_exists(
            context=mock_context, cursor=mock_cursor, file_pos_type="ITEM"
        )

    mock_context.log.info.assert_any_call(
        "No header found for ITEM, skipping table creation."
    )
    assert mock_cursor.execute.call_count == 1


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
def test__get_table_column_count_success(mock_context):
    """Unit test for test  get table column count success."""

    mock_cursor = MagicMock()
    mock_cursor.execute.return_value = None
    mock_cursor.fetchone.return_value = [5]

    count = _get_table_column_count(
        context=mock_context, cursor=mock_cursor, file_pos_type="ITEM"
    )

    # Assertions
    assert count == 5
    sql = mock_cursor.execute.call_args[0][0]
    assert "from MY_DB.information_schema.columns" in sql
    assert "and table_name = 'ITEM'" in sql
    assert "and column_name not in ('FILENAME', '_LOADED_AT')" in sql
    mock_context.log.info.assert_called_with("Table ITEM has 5 columns.")


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
def test__get_table_column_count_extended(mock_context):
    """Unit test for test  get table column count extended."""

    mock_cursor = MagicMock()
    mock_cursor.execute.return_value = None
    mock_cursor.fetchone.return_value = [8]

    count = _get_table_column_count(
        context=mock_context,
        cursor=mock_cursor,
        file_pos_type="SALES",
        extended=True,
        retailer="Walmart",
    )

    assert count == 8
    sql = mock_cursor.execute.call_args[0][0]
    assert "and table_name = 'SALES_EXTENDED_WALMART'" in sql
    mock_context.log.info.assert_called_with(
        "Table SALES_EXTENDED_Walmart has 8 columns."
    )


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
def test__get_table_column_count_error(mock_context):
    """Unit test for test  get table column count error."""

    mock_cursor = MagicMock()
    mock_cursor.execute.side_effect = Exception("DB error")

    with pytest.raises(Exception, match="DB error"):
        _get_table_column_count(
            context=mock_context, cursor=mock_cursor, file_pos_type="ITEM"
        )

    mock_context.log.error.assert_called_once()
    assert (
        "Error counting columns in table ITEM"
        in mock_context.log.error.call_args[0][0]
    )


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
@patch("sharkninja.sps.assets.utils._get_table_column_count")
def test__copy_into_snowflake_success(mock_get_col_count, mock_context):
    """Unit test for test  copy into snowflake success."""
    mock_get_col_count.return_value = 3  # Simulate 3 columns

    mock_cursor = MagicMock()

    _copy_into_snowflake_with_filename_and_date(
        context=mock_context, cursor=mock_cursor, file_pos_type="ITEM"
    )

    # Assert COPY SQL was executed
    copy_sql = mock_cursor.execute.call_args[0][0]
    assert 'COPY INTO "MY_DB"."SPS"."ITEM"' in copy_sql
    assert "$1" in copy_sql
    assert "$2" in copy_sql
    assert "$3" in copy_sql
    assert "metadata$filename as filename" in copy_sql
    assert "current_timestamp() as _loaded_at" in copy_sql
    assert 'FROM \'@"MY_DB"."SPS"."STG_ITEM"\'' in copy_sql
    assert "FILE_FORMAT = (" in copy_sql

    mock_cursor.execute.assert_called_once()
    mock_cursor.close.assert_called_once()
    mock_context.log.info.assert_any_call(
        "Data copied successfully into ITEM from stg_ITEM."
    )


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
@patch("sharkninja.sps.assets.utils._get_table_column_count")
def test__copy_into_snowflake_extended(mock_get_col_count, mock_context):
    """Unit test for test  copy into snowflake extended."""
    mock_get_col_count.return_value = 2

    mock_cursor = MagicMock()

    _copy_into_snowflake_with_filename_and_date(
        context=mock_context,
        cursor=mock_cursor,
        file_pos_type="SALES",
        extended=True,
        retailer="Target",
    )

    copy_sql = mock_cursor.execute.call_args[0][0]
    assert 'COPY INTO "MY_DB"."SPS"."SALES_EXTENDED_TARGET"' in copy_sql
    assert "$1" in copy_sql
    assert "$2" in copy_sql
    assert "metadata$filename as filename" in copy_sql
    assert "STG_SALES_EXTENDED_TARGET" in copy_sql

    mock_context.log.info.assert_any_call(
        "Data copied successfully into SALES_EXTENDED_Target from stg_SALES_EXTENDED_Target."
    )


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
@patch("sharkninja.sps.assets.utils._get_table_column_count")
def test__copy_into_snowflake_sql_error(mock_get_col_count, mock_context):
    """Unit test for test  copy into snowflake sql error."""
    mock_get_col_count.return_value = 1

    mock_cursor = MagicMock()
    mock_cursor.execute.side_effect = Exception("Snowflake COPY failed")

    with pytest.raises(Exception, match="Snowflake COPY failed"):
        _copy_into_snowflake_with_filename_and_date(
            context=mock_context, cursor=mock_cursor, file_pos_type="ITEM"
        )

    mock_cursor.close.assert_not_called()
    mock_context.log.error.assert_called_once()
    assert (
        "Error copying data into Snowflake"
        in mock_context.log.error.call_args[0][0]
    )


@patch("sharkninja.sps.assets.utils._SNOWFLAKE_DATABASE", "MY_DB")
@patch("sharkninja.sps.assets.utils._get_table_column_count")
def test__copy_into_snowflake_col_count_fails(mock_get_col_count):
    """Unit test for test  copy into snowflake col count fails."""
    mock_get_col_count.side_effect = Exception("Metadata failure")
    mock_cursor = MagicMock()

    with pytest.raises(Exception, match="Metadata failure"):
        _copy_into_snowflake_with_filename_and_date(
            context=mock_context, cursor=mock_cursor, file_pos_type="ITEM"
        )

    mock_cursor.execute.assert_not_called()
    mock_cursor.close.assert_not_called()


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
def test__delete_rogue_files_from_s3_success(mock_context):
    """Unit test for test  delete rogue files from s3 success."""
    # Arrange

    mock_s3 = MagicMock()
    mock_context.resources.new_s3_resource = mock_s3

    # Act
    _delete_rogue_files_from_s3(mock_context)

    # Assert
    mock_s3.delete_object.assert_any_call(
        Bucket="mock-bucket",
        Key="sps/ACTIVITY/SharkninjaOperatingLLC-DicksSportingGoods-ACTIVITY-202507130201346638-2872497.csv.gz",  # pylint: disable=C0301
    )
    mock_s3.delete_object.assert_any_call(
        Bucket="mock-bucket",
        Key="sps/ACTIVITY/SharkninjaOperatingLLC-TargetUSA-ACTIVITY-202507100627585702-2867448.csv.gz",  # pylint: disable=C0301
    )
    assert mock_s3.delete_object.call_count == 2

    mock_context.log.info.assert_any_call(
        "Deleting mis-formatted files from S3..."
    )
    mock_context.log.info.assert_any_call("Rogue files deleted successfully.")


@patch("sharkninja.sps.assets.utils._BUCKET", "mock-bucket")
def test__delete_rogue_files_from_s3_failure(mock_context):
    """Unit test for test  delete rogue files from s3 failure."""
    # Arrange

    mock_s3 = MagicMock()
    mock_s3.delete_object.side_effect = Exception("S3 deletion failed")
    mock_context.resources.new_s3_resource = mock_s3

    # Act & Assert
    with pytest.raises(Exception, match="S3 deletion failed"):
        _delete_rogue_files_from_s3(mock_context)

    mock_context.log.info.assert_called_with(
        "Deleting mis-formatted files from S3..."
    )
    mock_context.log.error.assert_called_once()
    assert (
        "Error deleting rogue files from S3"
        in mock_context.log.error.call_args[0][0]
    )


def test__skip_if_currently_running_with_active_runs(mock_context):
    """Unit test for test  skip if currently running with active runs."""
    mock_instance = MagicMock()
    mock_context.instance = mock_instance

    # Simulate 1 active run
    mock_instance.get_runs.return_value = ["dummy_run"]
    job_name = "my_test_job"

    result = _skip_if_currently_running(mock_context, job_name)

    assert isinstance(result, SkipReason)
    assert (
        result.skip_message
        == f"Job {job_name} is currently running. Skipping execution."
    )

    # Verify correct filters were passed
    filters_used: RunsFilter = mock_instance.get_runs.call_args[1]["filters"]
    assert filters_used.job_name == job_name
    assert set(filters_used.statuses) == {
        DagsterRunStatus.STARTED,
        DagsterRunStatus.QUEUED,
        DagsterRunStatus.STARTING,
    }


def test__skip_if_currently_running_with_no_runs(mock_context):
    """Unit test for test  skip if currently running with no runs."""
    mock_context.instance.get_runs.return_value = []

    result = _skip_if_currently_running(mock_context, "no_op_job")
    assert result is None
