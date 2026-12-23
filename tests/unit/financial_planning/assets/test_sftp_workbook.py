"""In this module are tests for the asset chain of one SFTP workbook."""

import gzip
import pathlib
import re
import shutil
from typing import Any, Final
from unittest import mock

import pytest

import dagster
from sharkninja.common import constants, division, utils
from sharkninja.financial_planning import _constants
from sharkninja.financial_planning.assets import _sftp_workbook
from tests.unit.financial_planning.assets import workbook_helpers

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_TABLE: Final = "example_workbook"
_SQL_DIR: Final = pathlib.Path(_sftp_workbook.__file__).parent.parent / "sql"
_RUN_ROW_COUNT_SCRIPT: Final = "select_run_row_count"
_SPEC: Final = _sftp_workbook.WorkbookSpec(
    table=_TABLE,
    file_name=workbook_helpers.FILE_NAME,
    sheet_name=workbook_helpers.SHEET,
    columns=workbook_helpers.COLUMNS,
)


@pytest.mark.parametrize(
    ("delivered", "passed"),
    [
        (list(workbook_helpers.COLUMNS), True),
        (list(reversed(workbook_helpers.COLUMNS)), True),
        (["product", "tariff_code", "rate_in_pct", "area"], False),
        ([*workbook_helpers.COLUMNS, "notes", ""], True),
        (list(workbook_helpers.COLUMNS[:-1]), False),
        ([*workbook_helpers.COLUMNS, "region"], False),
        ([], False),
    ],
)
def test_columns_are_declared(delivered: list[str], passed: bool) -> None:
    """Tests that a renamed, missing or repeated column fails the check.
    A different order or an extra column does not fail it."""
    result = _sftp_workbook._columns_are_declared(_SPEC, delivered)

    assert result.passed is passed
    assert result.severity == dagster.AssetCheckSeverity.ERROR


def test_a_csv_row_count_counts_records_not_lines(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a value with a line break counts as one row."""
    csv_path = tmp_path / "rows.csv"
    csv_path.write_text('"notes"\n"one\ntwo"\n"three"\n', encoding="utf-8")

    gzipped = utils.gzip_file_deterministically(csv_path)

    assert _sftp_workbook._csv_row_count(gzipped) == 2


def test_the_run_row_count_is_zero_without_rows_of_the_run() -> None:
    """Tests a table that has no rows of the file from this run."""
    client = mock.Mock()
    client.execute_domain_script.return_value = []

    assert not _sftp_workbook._run_row_count(client, _TABLE, "x.csv.gz")
    client.execute_domain_script.assert_called_once_with(
        _RUN_ROW_COUNT_SCRIPT,
        {"table_name": _TABLE, "object_name": "x.csv.gz"},
    )


def test_the_run_object_is_named_for_the_root_run() -> None:
    """Tests that a run and its retries write the same S3 object."""
    data_set = division.PartitionedDataSetDef(
        _constants.FINANCIAL_PLANNING, _TABLE
    )

    object_def = _sftp_workbook._RunObjectDef(
        data_set_def=data_set, root_run_id="abc-123"
    )

    assert str(object_def.path_relative_to_data_set) == "abc-123.csv.gz"
    assert object_def.path == data_set.path / "abc-123.csv.gz"


def test_the_spec_names_its_assets_and_pattern() -> None:
    """Tests the asset keys and the exact file name pattern."""
    assert [key.to_user_string() for key in _SPEC.asset_keys] == [
        f"{_TABLE}_local",
        f"{_TABLE}_gzipped",
        f"{_TABLE}_in_s3_bucket",
        f"{_TABLE}_snowflake_table",
    ]
    assert [
        asset.key for asset in _sftp_workbook.build_assets(_SPEC)
    ] == _SPEC.asset_keys
    assert re.match(_SPEC.file_pattern, workbook_helpers.FILE_NAME)
    assert not re.match(_SPEC.file_pattern, f"~${workbook_helpers.FILE_NAME}")
    assert not re.match(_SPEC.file_pattern, "Example.xlsx")


class _Snowflake:
    """A Snowflake connection that records its SQL and answers the scripts
    the chain runs."""

    def __init__(self, table_columns: list[str], run_rows: int) -> None:
        self.copies: list[str] = []
        self.scripts: list[str] = []
        self._table_columns = table_columns
        self._run_rows = run_rows

    def execute_string(self, sql: str) -> None:
        """Records a `COPY INTO`."""
        self.copies.append(sql)

    def execute_stream(self, stream: Any) -> list[list[tuple[Any, ...]]]:
        """Answers a script with the rows the chain reads from it."""
        sql = stream.getvalue()
        self.scripts.append(sql)
        if "copy_history" in sql.lower():
            return [[(self._run_rows,)]]
        if "information_schema" in sql.lower():
            return [[(column,) for column in self._table_columns]]
        return [[]]


def _materialize(
    workbook: pathlib.Path,
    snowflake_connection: _Snowflake,
    s3_client: mock.Mock,
    tags: dict[str, str] | None = None,
    sftp_mtime: int = 0,
) -> dagster.ExecuteInProcessResult:
    """The whole chain, run in process with SFTP, S3 and Snowflake
    stubbed, writing beside the workbook."""
    tmp_path = workbook.parent

    def download(
        _context: Any,
        _remote: pathlib.Path,
        _resource: Any,
        download_dir: pathlib.Path,
    ) -> pathlib.Path:
        download_dir.mkdir(parents=True, exist_ok=True)
        return pathlib.Path(shutil.copy(workbook, download_dir))

    sftp_resource = mock.Mock()
    sftp_resource.get_client.return_value.stat.return_value.st_mtime = (
        sftp_mtime
    )
    s3_resource = mock.Mock(
        aws_access_key_id="key-id", aws_secret_access_key="secret-key"
    )
    s3_resource.get_client.return_value = s3_client
    snowflake_resource = mock.MagicMock()
    snowflake_resource.get_connection.return_value.__enter__.return_value = (
        snowflake_connection
    )
    sql_dir = tmp_path / "sql"
    sql_dir.mkdir()
    (sql_dir / f"create_table_{_TABLE}.sql").write_text("CREATE TABLE ...;")
    shutil.copy(_SQL_DIR / f"{_RUN_ROW_COUNT_SCRIPT}.sql", sql_dir)
    with mock.patch.object(
        _sftp_workbook.sn_snowflake.Client,
        "_domain_sql_dir",
        new_callable=mock.PropertyMock,
        return_value=sql_dir,
    ), mock.patch.object(
        _sftp_workbook, "_DOWNLOAD_ROOT", tmp_path / "downloads"
    ), mock.patch.object(
        _sftp_workbook.utils, "download_file_from_sftp", side_effect=download
    ) as download_mock:
        result = dagster.materialize(
            _sftp_workbook.build_assets(_SPEC),
            resources={
                "finance_planning_sftp_resource": dagster.ResourceDefinition.hardcoded_resource(
                    sftp_resource
                ),
                "s3_resource": dagster.ResourceDefinition.hardcoded_resource(
                    s3_resource
                ),
                "snowflake": dagster.ResourceDefinition.hardcoded_resource(
                    snowflake_resource
                ),
                "io_manager": dagster.FilesystemIOManager(
                    base_dir=str(tmp_path / "io")
                ),
            },
            # Tagged like a sensor run, so the run writes no tag to the
            # instance; SQLite tables lock under parallel CI workers.
            tags={
                _sftp_workbook.SOURCE_MTIME_TAG: str(sftp_mtime),
                **(tags or {}),
            },
            raise_on_error=False,
        )
    assert download_mock.call_args.args[1] == (
        _sftp_workbook.SFTP_DIRECTORY / workbook_helpers.FILE_NAME
    )
    return result


def test_the_chain_appends_a_delivery_to_its_table(
    tmp_path: pathlib.Path,
) -> None:
    """Tests a whole run, from the SFTP download to the `COPY INTO`."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )
    connection = _Snowflake(
        [*workbook_helpers.COLUMNS, "_loaded_at", "_file_name"], 3
    )
    uploaded: list[str] = []
    s3_client = mock.Mock()
    s3_client.upload_file.side_effect = lambda path, _bucket, _key: (
        uploaded.extend(gzip.open(path, "rt").read().splitlines())
    )

    result = _materialize(
        workbook,
        connection,
        s3_client,
        tags={
            _sftp_workbook.SOURCE_FILE_TAG: workbook_helpers.FILE_NAME,
            _sftp_workbook.SOURCE_MTIME_TAG: "1760000000",
        },
        sftp_mtime=1_760_000_000,
    )

    assert result.success
    _local_path, bucket, key = s3_client.upload_file.call_args.args
    assert bucket == constants.BUCKET
    assert key.endswith(f"example-workbook/{result.run_id}.csv.gz")
    assert uploaded == [
        '"product","tariff_code","rate_in_pct","region"',
        '"Fryer","8508110000","0.25","NA"',
        ',,"0.1","EU"',
        '"Vacuum","850811","0","NA"',
    ]
    assert len(connection.copies) == 1
    copy = connection.copies[0]
    assert copy.startswith(
        f"COPY INTO {_TABLE} (product, tariff_code, rate_in_pct, region, "
        "_loaded_at, _file_name)"
    )
    assert f"'{workbook_helpers.FILE_NAME}'" in copy
    assert f"FILES = ('{result.run_id}.csv.gz')" in copy
    assert any(
        f"table_name => '{_TABLE}'" in sql
        and f"ENDSWITH(file_name, '{result.run_id}.csv.gz')" in sql
        for sql in connection.scripts
    )
    checks = {
        check.check_name: check.passed
        for check in result.get_asset_check_evaluations()
    }
    assert checks == {
        _sftp_workbook.COLUMNS_ARE_DECLARED_CHECK: True,
    }
    materialization = result.asset_materializations_for_node(
        f"{_TABLE}_snowflake_table"
    )[0]
    assert materialization.metadata["source_rows"].value == 3
    assert not (tmp_path / "downloads" / _TABLE / result.run_id).exists()


def test_a_drifted_header_stops_the_chain_before_s3(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a renamed column fails the blocking check. The job then
    uploads and loads nothing."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        [None, "Product", "Tariff Code", "Rate in %", "Area"],
        workbook_helpers.ROWS,
    )
    connection = _Snowflake([], 0)
    s3_client = mock.Mock()

    result = _materialize(workbook, connection, s3_client)

    assert not result.success
    s3_client.upload_file.assert_not_called()
    assert not connection.copies
    (check,) = result.get_asset_check_evaluations()
    assert not check.passed
    assert check.metadata["ignored_in_sheet"].value == ["area"]
    assert check.metadata["absent_from_sheet"].value == ["region"]


def test_an_extra_column_is_not_loaded(tmp_path: pathlib.Path) -> None:
    """Tests that the CSV excludes an undeclared column, such as a check
    formula. This holds when the column has an Excel error."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        [*workbook_helpers.HEADER, "Check"],
        [[*row, "#REF!"] for row in workbook_helpers.ROWS],
    )
    connection = _Snowflake(
        [*workbook_helpers.COLUMNS, "_loaded_at", "_file_name"], 3
    )
    uploaded: list[str] = []
    s3_client = mock.Mock()
    s3_client.upload_file.side_effect = lambda path, _bucket, _key: (
        uploaded.extend(gzip.open(path, "rt").read().splitlines())
    )

    result = _materialize(workbook, connection, s3_client)

    assert result.success
    assert uploaded[0] == '"product","tariff_code","rate_in_pct","region"'
    (check,) = result.get_asset_check_evaluations()
    assert check.passed
    assert check.metadata["ignored_in_sheet"].value == ["check"]


def test_rows_blank_in_every_declared_column_are_not_loaded(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a check column filled past the data adds no all-NULL rows."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        [*workbook_helpers.HEADER, "Check"],
        [
            *[[*row, "OK"] for row in workbook_helpers.ROWS],
            [None, None, None, None, None, "OK"],
            [None, None, None, None, None, "OK"],
        ],
    )
    connection = _Snowflake(
        [*workbook_helpers.COLUMNS, "_loaded_at", "_file_name"], 3
    )
    uploaded: list[str] = []
    s3_client = mock.Mock()
    s3_client.upload_file.side_effect = lambda path, _bucket, _key: (
        uploaded.extend(gzip.open(path, "rt").read().splitlines())
    )

    result = _materialize(workbook, connection, s3_client)

    assert result.success
    assert len(uploaded) == 4


def test_a_sheet_with_only_blank_declared_columns_has_no_data_rows(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that rows with a value only in another column fail the run."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        [*workbook_helpers.HEADER, "Check"],
        [[None, None, None, None, None, "OK"]],
    )
    s3_client = mock.Mock()

    result = _materialize(workbook, _Snowflake([], 0), s3_client)

    assert not result.success
    s3_client.upload_file.assert_not_called()
    assert any(
        "no data rows" in str(event.event_specific_data)
        for event in result.all_events
        if event.is_failure
    )


def test_a_fully_reheaded_sheet_fails_only_on_the_column_check(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a sheet with no declared column fails only the column
    check. It does not also fail for no data rows."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        [None, "A", "B", "C", "D"],
        workbook_helpers.ROWS,
    )

    result = _materialize(workbook, _Snowflake([], 0), mock.Mock())

    assert not result.success
    (check,) = result.get_asset_check_evaluations()
    assert not check.passed
    assert not any(
        "no data rows" in str(event.event_specific_data)
        for event in result.all_events
    )


def test_a_table_without_a_declared_column_fails_the_load(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that an older table without a declared column fails before the
    COPY. The failure names the column."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )
    connection = _Snowflake(["product", "_loaded_at", "_file_name"], 3)

    result = _materialize(workbook, connection, mock.Mock())

    assert not result.success
    assert not connection.copies
    assert any(
        "has no column ['tariff_code', 'rate_in_pct', 'region']"
        in str(event.event_specific_data)
        for event in result.all_events
        if event.is_failure
    )


def test_a_tag_for_another_file_fails_the_run() -> None:
    """Tests that a run cannot load a file that is not the spec's, for
    example the combined workbook."""
    context = dagster.build_asset_context()
    with mock.patch.object(
        type(context), "run", new_callable=mock.PropertyMock
    ) as run:
        run.return_value = mock.Mock(
            tags={
                _sftp_workbook.SOURCE_FILE_TAG: (
                    "America Landed Cost Assumptions.xlsx"
                )
            }
        )
        with pytest.raises(dagster.Failure, match="loads only"):
            _sftp_workbook._source_file(context, _SPEC)

        run.return_value = mock.Mock(tags={})
        assert (
            _sftp_workbook._source_file(context, _SPEC)
            == workbook_helpers.FILE_NAME
        )
