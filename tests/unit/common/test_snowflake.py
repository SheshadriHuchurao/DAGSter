"""In this module are tests for the module `snowflake`."""

import datetime
import decimal
import pathlib
import tempfile
from collections.abc import Iterator
from typing import IO
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.common import division, snowflake
from sharkninja.zoom.assets import engagement_report

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_snowflake_client() -> None:
    """Tests the class `snowflake.Client`."""
    context = dagster.build_asset_context()
    context.log.metadata["job_name"] = "a_job"
    context.log.metadata["op_name"] = "an_op"
    s3_resource = mock.Mock()
    aws_access_key_id = mock.PropertyMock()
    aws_secret_access_key = mock.PropertyMock()
    s3_resource_type = type(s3_resource)
    s3_resource_type.aws_access_key_id = aws_access_key_id
    s3_resource_type.aws_secret_access_key = aws_secret_access_key
    connection = mock.Mock()
    connection.execute_stream.return_value = ["It worked."]
    client = snowflake.Client(
        context.log,
        s3_resource,
        engagement_report._ENGAGEMENT_REPORTS,
        connection,
    )
    client.create_table_declare_schema()
    partition_def = division.DailyPartitionDef(
        data_set_def=engagement_report._ENGAGEMENT_REPORTS,
        date=datetime.date(2024, 7, 7),
    )
    client.copy_into_table(partition_def)
    assert aws_access_key_id.call_count == 2
    assert aws_secret_access_key.call_count == 2
    assert connection.execute_stream.call_count == 6
    assert connection.execute_stream.call_args_list[0][0][0].read() == (
        "CREATE SCHEMA IF NOT EXISTS zoom;\nUSE SCHEMA zoom;\n"
    )
    assert (
        connection.execute_stream.call_args_list[1][0][0]
        .read()
        .startswith("CREATE STAGE IF NOT EXISTS")
    )
    assert connection.execute_stream.call_args_list[2][0][0].read() == (
        "CREATE TAG IF NOT EXISTS git_hub_repo;\n"
        "CREATE TAG IF NOT EXISTS dagster_job;\n"
        "CREATE TAG IF NOT EXISTS dagster_op;\n"
    )
    assert (
        connection.execute_stream.call_args_list[3][0][0]
        .read()
        .startswith("CREATE TABLE IF NOT EXISTS")
    )
    assert (
        "SET TAG\ngit_hub_repo = 'sharkninjadata/dagster'"
    ) in connection.execute_stream.call_args_list[4][0][0].read()
    assert (
        connection.execute_stream.call_args_list[5][0][0]
        .read()
        .startswith("COPY INTO")
    )


def test_create_table_infer_schema() -> None:
    """Tests the method `create_table_infer_schema`."""
    context = dagster.build_asset_context()
    context.log.metadata["job_name"] = "a_job"
    context.log.metadata["op_name"] = "an_op"
    connection = mock.Mock()
    connection.execute_stream.return_value = [
        [
            (
                "the_table_name",
                "the_schema_name",
                "a_column_name",
                '{"type":"FIXED","precision":4,"scale":0,"nullable":true}',
            )
        ]
    ]
    client = snowflake.Client(
        context.log,
        mock.Mock(),
        engagement_report._ENGAGEMENT_REPORTS,
        connection,
    )
    client.create_table_infer_schema()
    assert connection.execute_stream.call_count == 4
    assert (
        connection.execute_stream.call_args_list[0][0][0]
        .read()
        .startswith("CREATE FILE FORMAT")
    )
    assert (
        connection.execute_stream.call_args_list[1][0][0]
        .read()
        .startswith("SHOW COLUMNS IN TABLE")
    )
    assert (
        connection.execute_stream.call_args_list[2][0][0]
        .read()
        .endswith(
            'ALTER COLUMN "a_column_name" SET DATA TYPE NUMBER(38, 0);\n'
        )
    )
    assert (
        "SET TAG\ngit_hub_repo = 'sharkninjadata/dagster'"
    ) in connection.execute_stream.call_args_list[3][0][0].read()


def test_truncate_table() -> None:
    """Tests the method `truncate_table`."""
    context = dagster.build_asset_context()
    connection = mock.Mock()
    client = snowflake.Client(
        context.log,
        mock.Mock(),
        engagement_report._ENGAGEMENT_REPORTS,
        connection,
    )
    with mock.patch.object(client, "_execute_common_script") as exec_mock:
        client.truncate_table()
        exec_mock.assert_called_once_with(
            "truncate_table",
            {
                division.DATA_SET_NAME: str(
                    engagement_report._ENGAGEMENT_REPORTS.data_set_name
                )
            },
        )


def test_copy_partitions_into_table() -> None:
    """Tests the method `copy_partitions_into_table`."""
    context = dagster.build_asset_context()
    connection = mock.Mock()
    client = snowflake.Client(
        context.log,
        mock.Mock(),
        engagement_report._ENGAGEMENT_REPORTS,
        connection,
    )
    partition_def_one = division.DailyPartitionDef(
        data_set_def=engagement_report._ENGAGEMENT_REPORTS,
        date=datetime.date(2024, 7, 7),
    )
    partition_def_two = division.DailyPartitionDef(
        data_set_def=engagement_report._ENGAGEMENT_REPORTS,
        date=datetime.date(2024, 7, 8),
    )
    with mock.patch.object(client, "_execute_common_script") as exec_mock:
        client.copy_partitions_into_table(
            [partition_def_one, partition_def_two]
        )
        expected_list = ", ".join(
            [
                f"'{pd.path_relative_to_data_set}'"
                for pd in (partition_def_one, partition_def_two)
            ]
        )
        exec_mock.assert_called_once_with(
            "copy_partitions_into_table",
            {
                division.DATA_SET_NAME: str(
                    engagement_report._ENGAGEMENT_REPORTS.data_set_name
                ),
                "file_list": expected_list,
            },
        )


def test_missing_columns_ignores_case() -> None:
    """Tests that `missing_columns` returns only the absent columns."""
    client = snowflake.Client(
        dagster.build_asset_context().log,
        mock.Mock(),
        engagement_report._ENGAGEMENT_REPORTS,
        mock.Mock(),
    )
    with mock.patch.object(
        client, "_get_column_names", return_value=["ID", "NAME"]
    ):
        assert client.missing_columns(["id", "region", "name"]) == ["region"]


def test_merge_partitions_into_table() -> None:
    """Tests the method `merge_partitions_into_table`."""
    context = dagster.build_asset_context()
    connection = mock.Mock()
    client = snowflake.Client(
        context.log,
        mock.Mock(),
        engagement_report._ENGAGEMENT_REPORTS,
        connection,
    )
    partition_def_one = division.DailyPartitionDef(
        data_set_def=engagement_report._ENGAGEMENT_REPORTS,
        date=datetime.date(2024, 7, 7),
    )
    partition_def_two = division.DailyPartitionDef(
        data_set_def=engagement_report._ENGAGEMENT_REPORTS,
        date=datetime.date(2024, 7, 8),
    )
    with (
        mock.patch.object(client, "_execute_common_script") as exec_mock,
        mock.patch.object(
            client, "_get_primary_key", return_value=["id"]
        ) as pk_mock,
        mock.patch.object(
            client,
            "_get_column_names",
            return_value=["id", "name", "updated_at"],
        ) as columns_mock,
    ):
        result = client.merge_partitions_into_table(
            [partition_def_one, partition_def_two]
        )
        assert result is exec_mock.return_value
        assert exec_mock.call_count == 3
        create_args = exec_mock.call_args_list[0][0]
        assert create_args == (
            "create_batch_table",
            {
                "batch_table_name": "engagement_reports_batch",
                division.DATA_SET_NAME: "engagement_reports",
            },
        )
        copy_args = exec_mock.call_args_list[1][0]
        expected_file_list = ", ".join(
            [
                f"'{pd.path_relative_to_data_set}'"
                for pd in (partition_def_one, partition_def_two)
            ]
        )
        assert copy_args == (
            "copy_into_batch_table",
            {
                "batch_table_name": "engagement_reports_batch",
                division.DATA_SET_NAME: "engagement_reports",
                "file_list": expected_file_list,
            },
        )
        merge_args = exec_mock.call_args_list[2][0]
        assert merge_args == (
            "merge",
            {
                "batch_table_name": "engagement_reports_batch",
                division.DATA_SET_NAME: "engagement_reports",
                "join_condition": (
                    "engagement_reports.id = engagement_reports_batch.id"
                ),
                "destination_column_names": "id, name, updated_at",
                "batch_column_names": (
                    "engagement_reports_batch.id, "
                    "engagement_reports_batch.name, "
                    "engagement_reports_batch.updated_at"
                ),
                "update_assignments": (
                    "engagement_reports.name = engagement_reports_batch.name, "
                    "engagement_reports.updated_at = "
                    "engagement_reports_batch.updated_at"
                ),
            },
        )
        pk_mock.assert_called_once_with()
        columns_mock.assert_called_once_with()


@pytest.mark.parametrize(
    "extension, expected_delimiter",
    [(division.COMPRESSED_CSV, ","), (".txt", "\t")],
)
def test_copy_into_table_loaded_time_sets_delimiter(
    extension: str, expected_delimiter: str
) -> None:
    """Tests the method `copy_into_table_loaded_time`."""
    context = dagster.build_asset_context()
    data_set_def = division.UnpartitionedDataSetDef(
        domain_name=division.DomainName("zoom"),
        raw_data_set_name="engagement_reports",
        extension=extension,
    )
    client = snowflake.Client(
        context.log, mock.Mock(), data_set_def, mock.Mock()
    )
    with mock.patch.object(client, "_execute_common_script") as exec_mock:
        client.copy_into_table_loaded_time()
        exec_mock.assert_called_once()
        mapping = exec_mock.call_args[0][1]
        assert mapping["delimiter"] == expected_delimiter
        assert mapping["file"] == data_set_def.path.name


def test_copy_file_into_table(tmp_path: pathlib.Path) -> None:
    """Tests the method `copy_file_into_table`."""
    context = dagster.build_asset_context()
    connection = mock.Mock()
    client = snowflake.Client(
        context.log,
        mock.Mock(),
        engagement_report._ENGAGEMENT_REPORTS,
        connection,
    )
    file_path = tmp_path / "dummy.csv"
    file_path.write_text("data")
    with (
        mock.patch.object(
            client, "create_table_declare_schema"
        ) as create_mock,
        mock.patch.object(
            client,
            "_get_column_names",
            return_value=["col1", "_loaded_at", "_file_name"],
        ) as cols_mock,
        mock.patch.object(
            client, "_assemble_copy_into", return_value="SQL"
        ) as asm_mock,
    ):
        client.copy_file_into_table(file_path.name)
        create_mock.assert_called_once_with()
        cols_mock.assert_called_once_with()
        asm_mock.assert_called_once_with(
            [
                "col1",
                "_loaded_at",
                "_file_name",
            ],
            file_path.name,
            None,
        )
        connection.execute_string.assert_called_once_with("SQL")


def test_assemble_copy_into() -> None:
    """Tests the method `_assemble_copy_into`."""
    context = dagster.build_asset_context()
    client = snowflake.Client(
        context.log,
        mock.Mock(),
        engagement_report._ENGAGEMENT_REPORTS,
        mock.Mock(),
    )
    columns = ["A", "B", "_LOADED_AT", "_FILE_NAME"]
    file_path = pathlib.Path("file.csv")
    fixed_time = datetime.datetime(
        2023, 12, 25, 1, 2, 3, tzinfo=datetime.timezone.utc
    )
    with mock.patch("sharkninja.common.snowflake.datetime") as dt:
        dt.datetime.now.return_value = fixed_time
        dt.timezone = datetime.timezone
        result = client._assemble_copy_into(columns, file_path.name, None)
    expected = (
        "COPY INTO engagement_reports (a, b, _loaded_at, _file_name)\n"
        "FROM (\n"
        "SELECT $1, $2, '2023-12-25T01:02:03+00:00', 'file.csv'\n"
        "FROM @engagement_reports)\n"
        "FILES = ('engagement-reports')\n"
        "FILE_FORMAT = (SKIP_HEADER = 1, FIELD_OPTIONALLY_ENCLOSED_BY = '\"');"
    )
    assert result == expected


def test_assemble_copy_into_keeps_table_order_with_system_columns_first() -> (
    None
):
    """Tests that system columns can be in any position. Each expression
    matches its own column."""
    context = dagster.build_asset_context()
    client = snowflake.Client(
        context.log,
        mock.Mock(),
        engagement_report._ENGAGEMENT_REPORTS,
        mock.Mock(),
    )
    columns = ["A", "_LOADED_AT", "B", "_FILE_NAME", "C"]
    fixed_time = datetime.datetime(
        2023, 12, 25, 1, 2, 3, tzinfo=datetime.timezone.utc
    )
    with mock.patch("sharkninja.common.snowflake.datetime") as dt:
        dt.datetime.now.return_value = fixed_time
        dt.timezone = datetime.timezone
        positional = client._assemble_copy_into(columns, "file.csv", None)
        mapped = client._assemble_copy_into(
            columns, "file.csv", None, source_columns=["c", "a", "b"]
        )
    loaded = "'2023-12-25T01:02:03+00:00'"
    assert f"SELECT $1, {loaded}, $2, 'file.csv', $3\n" in positional
    assert f"SELECT $2, {loaded}, $3, 'file.csv', $1\n" in mapped


def _stage_client(
    connection: mock.Mock, s3_resource: mock.Mock
) -> snowflake.Client:
    """A client wired to the given connection and S3 resource."""
    context = dagster.build_asset_context()
    return snowflake.Client(
        context.log,
        s3_resource,
        engagement_report._ENGAGEMENT_REPORTS,
        connection,
    )


def test_create_stage_from_env_vars_is_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rendered stage DDL every existing module already depends on.

    `create_stage_from_env_vars` was refactored onto a shared private helper
    when `create_stage_from_resource` was added. Its signature, the bucket it
    reads and the SQL it renders must all be exactly what they were, since
    every other domain calls it.
    """
    monkeypatch.setenv("DAGSTER_AWS_BUCKET", "a-bucket")
    monkeypatch.setenv("DAGSTER_AWS_ACCESS_KEY_ID", "a-key-id")
    monkeypatch.setenv("DAGSTER_AWS_SECRET_ACCESS_KEY", "a-secret")
    connection = mock.Mock()
    connection.execute_stream.return_value = []
    client = _stage_client(connection, mock.Mock())

    client.create_stage_from_env_vars("a/prefix", "a_stage")

    connection.execute_stream.assert_called_once()
    rendered = connection.execute_stream.call_args[0][0].read()
    assert "CREATE OR REPLACE STAGE a_stage" in rendered
    assert "s3://a-bucket/a/prefix/" in rendered
    assert "AWS_KEY_ID = 'a-key-id'" in rendered
    assert "AWS_SECRET_KEY = 'a-secret'" in rendered


def test_create_stage_from_resource_uses_the_bucket_it_is_given() -> None:
    """The stage DDL for a domain whose bucket is not DAGSTER_AWS_BUCKET.

    FrontRow reads the shared SFTP bucket, so the bucket arrives as an
    argument rather than from the environment.
    """
    connection = mock.Mock()
    connection.execute_stream.return_value = []
    s3_resource = mock.Mock()
    s3_resource.aws_access_key_id = "another-key-id"
    s3_resource.aws_secret_access_key = "another-secret"
    client = _stage_client(connection, mock.Mock())

    client.create_stage_from_resource(
        s3_resource=s3_resource,
        bucket="another-bucket",
        s3_prefix="another/prefix",
        stage_name="another_stage",
    )

    rendered = connection.execute_stream.call_args[0][0].read()
    assert "CREATE OR REPLACE STAGE another_stage" in rendered
    assert "s3://another-bucket/another/prefix/" in rendered
    assert "AWS_KEY_ID = 'another-key-id'" in rendered
    assert "AWS_SECRET_KEY = 'another-secret'" in rendered


def test_both_stage_methods_render_identical_sql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Proof the two entry points share one implementation.

    Given the same bucket, prefix, stage and credentials, the refactor is only
    correct if the two methods produce byte-identical DDL.
    """
    monkeypatch.setenv("DAGSTER_AWS_BUCKET", "same-bucket")
    monkeypatch.setenv("DAGSTER_AWS_ACCESS_KEY_ID", "same-key-id")
    monkeypatch.setenv("DAGSTER_AWS_SECRET_ACCESS_KEY", "same-secret")
    s3_resource = mock.Mock()
    s3_resource.aws_access_key_id = "same-key-id"
    s3_resource.aws_secret_access_key = "same-secret"

    from_env_connection = mock.Mock()
    from_env_connection.execute_stream.return_value = []
    _stage_client(from_env_connection, mock.Mock()).create_stage_from_env_vars(
        "same/prefix", "same_stage"
    )

    from_resource_connection = mock.Mock()
    from_resource_connection.execute_stream.return_value = []
    _stage_client(
        from_resource_connection, mock.Mock()
    ).create_stage_from_resource(
        s3_resource=s3_resource,
        bucket="same-bucket",
        s3_prefix="same/prefix",
        stage_name="same_stage",
    )

    assert (
        from_env_connection.execute_stream.call_args[0][0].read()
        == from_resource_connection.execute_stream.call_args[0][0].read()
    )


@pytest.mark.parametrize(
    "key_id,secret_key",
    [("", "a-secret"), ("a-key-id", ""), (None, "a-secret")],
)
def test_create_stage_from_resource_rejects_unusable_credentials(
    key_id: object, secret_key: object
) -> None:
    """The failure an unresolved EnvVar produces, raised where it is readable.

    An unresolved `EnvVar` arrives as an empty string, which would otherwise
    build a stage that fails much later at COPY with a far less obvious error.
    """
    s3_resource = mock.Mock()
    s3_resource.aws_access_key_id = key_id
    s3_resource.aws_secret_access_key = secret_key
    connection = mock.Mock()
    client = _stage_client(connection, mock.Mock())

    with pytest.raises(ValueError, match="AWS credentials"):
        client.create_stage_from_resource(
            s3_resource=s3_resource,
            bucket="a-bucket",
            s3_prefix="a/prefix",
            stage_name="a_stage",
        )
    connection.execute_stream.assert_not_called()


@pytest.fixture(name="spool")
def _spool() -> Iterator[IO[bytes]]:
    """A temporary binary file that holds a query's result for a test."""
    with tempfile.TemporaryFile() as file:
        yield file


def _stream_domain_query(
    tmp_path: pathlib.Path,
    connection: mock.Mock,
    spool: IO[bytes],
    batch_size: int = 2,
    logger: mock.Mock | None = None,
) -> snowflake.SpooledRows:
    """The result of ``SELECT a FROM t;``, read through a client on the
    connection."""
    (tmp_path / "select_rows.sql").write_text("SELECT {column} FROM t;")
    client = _stage_client(connection, mock.Mock())
    if logger is not None:
        client._logger = logger
    with mock.patch.object(
        snowflake.Client,
        "_domain_sql_dir",
        new_callable=mock.PropertyMock,
        return_value=tmp_path,
    ):
        return client.stream_domain_query(
            "select_rows", {"column": "a"}, batch_size, spool
        )


def test_stream_domain_query_downloads_the_result_before_the_first_batch(
    tmp_path: pathlib.Path, spool: IO[bytes]
) -> None:
    """The cursor closes before the first batch, so a slow reader cannot
    outlive the result links. The caller's spool stays open."""
    connection = mock.Mock()
    cursor = connection.cursor.return_value
    cursor.fetchmany.side_effect = [[(1,), (2,)], [(3,)], []]

    result = _stream_domain_query(tmp_path, connection, spool)

    cursor.execute.assert_called_once_with("SELECT a FROM t;")
    assert cursor.fetchmany.call_count == 3
    cursor.fetchmany.assert_called_with(2)
    cursor.close.assert_called_once()
    assert list(result.batches) == [[(1,), (2,)], [(3,)]]
    assert cursor.fetchmany.call_count == 3
    assert not spool.closed


def test_stream_domain_query_counts_the_rows_before_the_first_batch(
    tmp_path: pathlib.Path, spool: IO[bytes]
) -> None:
    """The row and batch counts are known before a batch is read, so a
    reader can show its progress against them."""
    connection = mock.Mock()
    connection.cursor.return_value.fetchmany.side_effect = [
        [(1,), (2,)],
        [(3,)],
        [],
    ]

    result = _stream_domain_query(tmp_path, connection, spool)

    assert (result.row_count, result.batch_count) == (3, 2)


def test_stream_domain_query_keeps_the_type_of_each_value(
    tmp_path: pathlib.Path, spool: IO[bytes]
) -> None:
    """A value reads back from the file as the type that the connector
    returned."""
    row = (
        '{\n  "order_id": "00103802826"\n}',
        decimal.Decimal("12.30"),
        datetime.datetime(2026, 10, 22, 18, 6, tzinfo=datetime.UTC),
        datetime.date(2023, 6, 1),
        None,
        "Caf\u00e9 \u2615",
    )
    connection = mock.Mock()
    connection.cursor.return_value.fetchmany.side_effect = [[row], []]

    batches = list(_stream_domain_query(tmp_path, connection, spool).batches)

    assert batches == [[row]]
    assert [type(value) for value in batches[0][0]] == [
        type(value) for value in row
    ]


def test_stream_domain_query_returns_no_batches_for_an_empty_result(
    tmp_path: pathlib.Path, spool: IO[bytes]
) -> None:
    """A query without rows gives no batches and still closes the cursor."""
    connection = mock.Mock()
    cursor = connection.cursor.return_value
    cursor.fetchmany.return_value = []

    result = _stream_domain_query(tmp_path, connection, spool)

    assert (result.row_count, result.batch_count) == (0, 0)
    assert not list(result.batches)
    cursor.close.assert_called_once()


def test_stream_domain_query_reads_from_where_the_result_starts(
    tmp_path: pathlib.Path, spool: IO[bytes]
) -> None:
    """A spool that already holds other bytes keeps them, and the batches
    come from the result written after them."""
    spool.write(b"bytes from before")
    connection = mock.Mock()
    connection.cursor.return_value.fetchmany.side_effect = [[(1,)], []]

    batches = list(_stream_domain_query(tmp_path, connection, spool).batches)

    assert batches == [[(1,)]]
    spool.seek(0)
    assert spool.read(17) == b"bytes from before"


def test_stream_domain_query_closes_the_cursor_when_the_download_fails(
    tmp_path: pathlib.Path, spool: IO[bytes]
) -> None:
    """A failure part way through the download closes the cursor and reaches
    the caller, whose own block then closes the spool."""
    connection = mock.Mock()
    cursor = connection.cursor.return_value
    cursor.fetchmany.side_effect = [
        [(1,)],
        RuntimeError("000403: 403: HTTP 403: Forbidden"),
    ]

    with pytest.raises(RuntimeError, match="403"):
        _stream_domain_query(tmp_path, connection, spool)

    cursor.close.assert_called_once()


def test_stream_domain_query_logs_the_size_of_the_download(
    tmp_path: pathlib.Path, spool: IO[bytes]
) -> None:
    """The run log shows how many rows the file holds, and its size."""
    connection = mock.Mock()
    connection.cursor.return_value.fetchmany.side_effect = [
        [(1,), (2,)],
        [(3,)],
        [],
    ]
    logger = mock.Mock()

    _stream_domain_query(tmp_path, connection, spool, logger=logger)

    message, row_count, megabytes = logger.info.call_args.args
    assert message == "Downloaded %d rows into a %.1f MB temporary file"
    assert row_count == 3
    assert 0 < megabytes < 1


class TestWritePandasToTempTable:
    """Tests for the write_pandas_to_temp_table helper."""

    @mock.patch("snowflake.connector.pandas_tools.write_pandas")
    def test_returns_row_count_on_success(
        self, mock_wp: mock.MagicMock
    ) -> None:
        """Row count is returned when write_pandas succeeds."""
        df = pd.DataFrame({"A": [1, 2, 3]})
        mock_wp.return_value = (True, [], 3, None)
        conn = mock.MagicMock()

        result = snowflake.write_pandas_to_temp_table(
            conn, df, "DB", "SCH", "TBL"
        )

        assert result == 3
        call_kwargs = mock_wp.call_args[1]
        assert call_kwargs["table_name"] == "_STG_TBL"
        assert call_kwargs["table_type"] == "temporary"
        assert call_kwargs["overwrite"] is True
        assert call_kwargs["quote_identifiers"] is True
        assert call_kwargs["use_logical_type"] is True

    @mock.patch("snowflake.connector.pandas_tools.write_pandas")
    def test_raises_on_failure(self, mock_wp: mock.MagicMock) -> None:
        """RuntimeError is raised when write_pandas reports failure."""
        df = pd.DataFrame({"A": [1, 2]})
        mock_wp.return_value = (False, [], 0, "error output")

        with pytest.raises(RuntimeError, match="write_pandas reported"):
            snowflake.write_pandas_to_temp_table(
                mock.MagicMock(), df, "DB", "SCH", "TBL"
            )

    @mock.patch("snowflake.connector.pandas_tools.write_pandas")
    def test_raises_on_row_count_mismatch(
        self, mock_wp: mock.MagicMock
    ) -> None:
        """RuntimeError is raised when row count doesn't match DataFrame."""
        df = pd.DataFrame({"A": [1, 2]})
        mock_wp.return_value = (True, [], 1, None)

        with pytest.raises(RuntimeError, match="write_pandas reported 1/2"):
            snowflake.write_pandas_to_temp_table(
                mock.MagicMock(), df, "DB", "SCH", "TBL"
            )

    def test_empty_dataframe_raises(self) -> None:
        """ValueError is raised when the DataFrame has zero rows."""
        df = pd.DataFrame({"A": pd.Series([], dtype=str)})
        with pytest.raises(ValueError, match="empty DataFrame"):
            snowflake.write_pandas_to_temp_table(
                mock.MagicMock(), df, "DB", "SCH", "TBL"
            )


class TestReplaceTableWithCopyGrants:
    """Tests for the replace_table_with_copy_grants helper."""

    def test_executes_crtas_sql(self) -> None:
        """CRTAS SQL is executed with target and source FQNs."""
        conn = mock.MagicMock()
        snowflake.replace_table_with_copy_grants(
            conn, '"DB"."SCH"."TBL"', '"DB"."SCH"."_STG_TBL"'
        )
        conn.cursor.return_value.execute.assert_called_once_with(
            'CREATE OR REPLACE TABLE "DB"."SCH"."TBL" '
            'COPY GRANTS AS SELECT * FROM "DB"."SCH"."_STG_TBL"'
        )


class TestAlterColumnSetNotNull:
    """Tests for the alter_column_set_not_null helper."""

    def test_executes_alter_sql(self) -> None:
        """ALTER TABLE SQL is executed with quoted column."""
        conn = mock.MagicMock()
        snowflake.alter_column_set_not_null(
            conn, '"DB"."SCH"."TBL"', "_LOADED_AT"
        )
        sql = conn.cursor.return_value.execute.call_args[0][0]
        assert "ALTER TABLE" in sql
        assert "SET NOT NULL" in sql
        assert '"_LOADED_AT"' in sql

    def test_escapes_embedded_quotes(self) -> None:
        """Column names with embedded quotes are escaped."""
        conn = mock.MagicMock()
        snowflake.alter_column_set_not_null(
            conn, '"DB"."SCH"."TBL"', 'col"name'
        )
        sql = conn.cursor.return_value.execute.call_args[0][0]
        assert '"col""name"' in sql
