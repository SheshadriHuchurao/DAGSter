import re
from unittest.mock import MagicMock, call, mock_open, patch

import pytest

from sharkninja.hootsuite.assets import utils


@pytest.fixture
def mock_context():
    ctx = MagicMock()
    ctx.log.info = MagicMock()
    ctx.log.error = MagicMock()
    return ctx


@patch("paramiko.Transport")
@patch("paramiko.SFTPClient.from_transport")
def test_connect_to_sftp_success(
    mock_from_transport, mock_transport, mock_context
):
    mock_sftp = MagicMock()
    mock_from_transport.return_value = mock_sftp
    sftp = utils.connect_to_sftp(mock_context, "host", "user", "pass")
    assert sftp == mock_sftp


@patch("paramiko.Transport", side_effect=Exception("error"))
def test_connect_to_sftp_failure(mock_transport, mock_context):
    sftp = utils.connect_to_sftp(mock_context, "host", "user", "pass")
    assert sftp is None


@patch("boto3.client")
def test_create_s3_client_success(mock_boto_client, mock_context):
    s3_client = MagicMock()
    mock_boto_client.return_value = s3_client
    client = utils.create_s3_client(mock_context, "key", "secret")
    assert client == s3_client


@patch("boto3.client", side_effect=Exception("boom"))
def test_create_s3_client_failure(mock_boto_client, mock_context):
    with pytest.raises(Exception):
        utils.create_s3_client(mock_context, "key", "secret")


@patch("os.getenv", side_effect=lambda k: f"{k}_VALUE")
@patch("snowflake.connector.connect")
def test_connect_to_snowflake_success(mock_connect, mock_getenv, mock_context):
    conn = MagicMock()
    mock_connect.return_value = conn
    result = utils.connect_to_snowflake(mock_context)
    assert result == conn


@patch(
    "snowflake.connector.connect", side_effect=Exception("connection error")
)
def test_connect_to_snowflake_failure(mock_connect, mock_context):
    result = utils.connect_to_snowflake(mock_context)
    assert result is None


def test_create_snowflake_table(mock_context):
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value = mock_cursor
    table = "my_table"
    columns = ["col1", "ga:Item list click through rate", 'with"quote']

    utils.create_snowflake_table(mock_context, mock_conn, table, columns)

    def normalize_sql(sql):
        sql = re.sub(r"\s+", " ", sql).strip()
        sql = re.sub(r"\(\s+", "(", sql)
        sql = re.sub(r"\s+\)", ")", sql)
        return sql

    executed_calls = [
        normalize_sql(call.args[0])
        for call in mock_cursor.execute.call_args_list
    ]

    expected_calls = [
        normalize_sql(f"DROP TABLE IF EXISTS {table}"),
        normalize_sql(
            "CREATE TABLE IF NOT EXISTS my_table ("
            '"COL1" STRING, "GA:ITEM LIST CLICK THROUGH RATE" STRING, '
            '"WITH""QUOTE" STRING)'
        ),
    ]

    for expected in expected_calls:
        assert (
            expected in executed_calls
        ), f"Expected SQL not found: {expected}"


def test_create_snowflake_table_error(mock_context):
    mock_conn = MagicMock()
    mock_conn.cursor.side_effect = Exception("snowflake fail")
    with pytest.raises(Exception):
        utils.create_snowflake_table(mock_context, mock_conn, "t", ["c"])


def test_create_snowflake_stage(mock_context):
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value = mock_cursor

    result = utils.create_snowflake_stage(
        mock_context,
        mock_conn,
        "stage_name",
        "bucket",
        "path",
        "access",
        "secret",
    )
    assert result == "stage_name"
    assert mock_cursor.execute.call_count == 1


def test_create_snowflake_stage_error(mock_context):
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.execute.side_effect = Exception("stage error")
    mock_conn.cursor.return_value = mock_cursor

    with pytest.raises(Exception):
        utils.create_snowflake_stage(
            mock_context, mock_conn, "stage", "bucket", "path", "key", "secret"
        )


def test_copy_into_snowflake_with_date(mock_context):
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value = mock_cursor

    utils.copy_into_snowflake_with_date(
        mock_context, mock_conn, "my_table", "my_stage"
    )
    executed_sql = [
        call.args[0] for call in mock_cursor.execute.call_args_list
    ]
    assert mock_cursor.execute.call_count == 3
    assert any(
        "ADD COLUMN IF NOT EXISTS loaded_at" in sql for sql in executed_sql
    )


def test_copy_into_snowflake_with_date_error(mock_context):
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.execute.side_effect = Exception("copy error")
    mock_conn.cursor.return_value = mock_cursor

    with pytest.raises(Exception):
        utils.copy_into_snowflake_with_date(mock_context, mock_conn, "t", "s")


# New tests for the helper functions
@patch("builtins.open", new_callable=mock_open, read_data='{"key1": "value1"}')
def test_load_tracker_success(mock_file, mock_context):
    mock_s3 = MagicMock()
    result = utils.load_tracker(
        mock_context, mock_s3, "bucket", "hootsuite/tracker.json"
    )
    assert result == {"key1": "value1"}
    mock_s3.download_file.assert_called_once_with(
        "bucket", "hootsuite/tracker.json", "local_tracker.json"
    )


def test_load_tracker_not_found(mock_context):
    mock_s3 = MagicMock()
    mock_s3.download_file.side_effect = Exception("Not found")
    result = utils.load_tracker(
        mock_context, mock_s3, "bucket", "hootsuite/tracker.json"
    )
    assert result == {}
    mock_s3.download_file.assert_called_once_with(
        "bucket", "hootsuite/tracker.json", "local_tracker.json"
    )


@patch("builtins.open", new_callable=mock_open)
def test_save_tracker(mock_file, mock_context):
    mock_s3 = MagicMock()
    tracker = {"key1": "value1"}
    utils.save_tracker(
        mock_context, mock_s3, "bucket", "hootsuite/tracker.json", tracker
    )
    mock_s3.upload_file.assert_called_once_with(
        "local_tracker.json", "bucket", "hootsuite/tracker.json"
    )
    mock_file().write.assert_called()


@patch("os.remove")
@patch(
    "builtins.open", new_callable=mock_open, read_data="col1,col2\nval1,val2\n"
)
def test_process_single_file(mock_file, mock_remove, mock_context):
    mock_sftp = MagicMock()
    mock_s3 = MagicMock()
    mock_snowflake_conn = MagicMock()

    s3_key = utils.process_single_file(
        mock_context,
        mock_sftp,
        mock_s3,
        "bucket",
        "/export/2023-01-01/test.csv",
        "test.csv",
        "2023-01-01",
        mock_snowflake_conn,
    )

    assert s3_key == "hootsuite/test/test_2023-01-01.csv"
    mock_sftp.get.assert_called_once()
    mock_s3.upload_file.assert_called_once()
    mock_remove.assert_called_once_with("temp_test.csv")


@patch("sharkninja.hootsuite.assets.utils.load_tracker")
@patch("sharkninja.hootsuite.assets.utils.save_tracker")
@patch("sharkninja.hootsuite.assets.utils.process_single_file")
@patch("sharkninja.hootsuite.assets.utils.create_s3_client")
def test_download_and_upload_to_s3_minimal_flow(
    mock_create_s3,
    mock_process_single_file,
    mock_save_tracker,
    mock_load_tracker,
    mock_context,
):
    # Setup mocks
    mock_s3 = MagicMock()
    mock_create_s3.return_value = mock_s3

    mock_sftp = MagicMock()
    mock_sftp.listdir.side_effect = [
        ["2023-01-01"],
        ["facebook_metrics_daily.csv"],
    ]

    mock_load_tracker.return_value = {}
    mock_process_single_file.return_value = "hootsuite/facebook_metrics_daily/facebook_metrics_daily_2023-01-01.csv"

    # Call the function
    utils.download_and_upload_to_s3(
        context=mock_context,
        sftp=mock_sftp,
        bucket_name="my-bucket",
        file_type="facebook_metrics_daily",
        aws_access_key_id="key",
        aws_secret_access_key="secret",
        snowflake_conn=MagicMock(),
    )

    # Verify calls
    mock_create_s3.assert_called_once()
    mock_load_tracker.assert_called_once()
    mock_process_single_file.assert_called_once()
    mock_save_tracker.assert_called_once()
