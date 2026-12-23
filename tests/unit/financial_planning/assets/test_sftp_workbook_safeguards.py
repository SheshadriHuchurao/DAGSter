"""In this module are tests for the safeguards of the SFTP workbook chain.
A bad delivery fails its run, and a retry never loads a row twice."""

import dataclasses
import gzip
import pathlib
import re
import shutil
from collections.abc import Iterator
from typing import Any, cast
from unittest import mock

import pytest

import dagster
from sharkninja.common import division, utils
from sharkninja.financial_planning import _constants
from sharkninja.financial_planning.assets import (
    _sftp_workbook,
    _workbook_reader,
)
from tests.unit.financial_planning.assets import (
    test_sftp_workbook,
    workbook_helpers,
)

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_a_load_without_every_row_fails_the_run(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a `COPY` that loads no file, for example one skipped by
    Snowflake, fails the run, so it is not recorded as a delivery."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )
    connection = test_sftp_workbook._Snowflake(
        [*workbook_helpers.COLUMNS, "_loaded_at", "_file_name"], 0
    )

    result = test_sftp_workbook._materialize(workbook, connection, mock.Mock())

    assert not result.success
    assert len(connection.copies) == 1
    assert not result.asset_materializations_for_node(
        f"{test_sftp_workbook._TABLE}_snowflake_table"
    )


def test_an_unreadable_cell_stops_the_chain_before_s3(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that an Excel error cell fails the run before anything is
    uploaded, instead of loading as NULL."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        [[None, "#REF!", 1, 0.25, "NA"]],
    )
    s3_client = mock.Mock()

    result = test_sftp_workbook._materialize(
        workbook, test_sftp_workbook._Snowflake([], 0), s3_client
    )

    assert not result.success
    s3_client.upload_file.assert_not_called()


@pytest.mark.parametrize(
    ("cell", "loads"),
    [("#N/A", True), ("#REF!", False)],
    ids=["a #N/A", "another Excel error"],
)
def test_only_a_na_cell_loads_as_null_when_the_spec_allows_it(
    tmp_path: pathlib.Path, cell: str, loads: bool
) -> None:
    """Tests that a spec with `na_loads_as_null` loads a `#N/A` cell as NULL
    and still fails the run on any other Excel error."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        [[None, "Fryer", cell, 0.25, "NA"]],
    )
    uploaded: list[str] = []
    s3_client = mock.Mock()
    s3_client.upload_file.side_effect = lambda path, _bucket, _key: (
        uploaded.extend(gzip.open(path, "rt").read().splitlines())
    )
    connection = test_sftp_workbook._Snowflake(
        [*workbook_helpers.COLUMNS, "_loaded_at", "_file_name"], 1
    )

    na_spec = dataclasses.replace(
        test_sftp_workbook._SPEC, na_loads_as_null=True
    )
    with mock.patch.object(test_sftp_workbook, "_SPEC", na_spec):
        result = test_sftp_workbook._materialize(
            workbook, connection, s3_client
        )

    assert result.success is loads
    if loads:
        assert uploaded[1] == '"Fryer",,"0.25","NA"'
    else:
        s3_client.upload_file.assert_not_called()


def test_a_file_changed_after_the_run_started_fails_the_run(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a run does not load a newer file than its own. The newer
    file must not use this run's S3 object."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )
    s3_client = mock.Mock()

    result = test_sftp_workbook._materialize(
        workbook,
        test_sftp_workbook._Snowflake([], 0),
        s3_client,
        tags={_sftp_workbook.SOURCE_MTIME_TAG: "1760000000"},
        sftp_mtime=1_760_000_999,
    )

    assert not result.success
    s3_client.upload_file.assert_not_called()


def test_a_header_only_file_fails_the_run(tmp_path: pathlib.Path) -> None:
    """Tests that a delivery without data rows is not recorded as a load, so
    the table's freshness check still flags the gap."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME, workbook_helpers.HEADER, []
    )
    s3_client = mock.Mock()

    result = test_sftp_workbook._materialize(
        workbook, test_sftp_workbook._Snowflake([], 0), s3_client
    )

    assert not result.success
    s3_client.upload_file.assert_not_called()
    assert not result.asset_materializations_for_node(
        f"{test_sftp_workbook._TABLE}_snowflake_table"
    )


@pytest.mark.parametrize(
    ("tags", "added_tags"),
    [
        ({}, {_sftp_workbook.SOURCE_MTIME_TAG: "7"}),
        ({_sftp_workbook.SOURCE_MTIME_TAG: "5"}, None),
    ],
    ids=["an untagged run", "a tagged run"],
)
def test_the_expected_version_is_taken_before_the_download(
    tags: dict[str, str], added_tags: dict[str, str] | None
) -> None:
    """Tests that an untagged run stores the file version before download.
    Its retries expect that version. A tagged run keeps its tag."""
    context = mock.Mock()
    context.run.tags = tags
    sftp_resource = mock.Mock()
    sftp_resource.get_client.return_value.stat.return_value.st_mtime = 7

    with mock.patch.object(_sftp_workbook.sftp, "close_client"):
        expected = _sftp_workbook._expected_version(
            context, sftp_resource, pathlib.Path("/a/b.xlsx")
        )

    if added_tags is None:
        assert expected == "5"
        context.instance.add_run_tags.assert_not_called()
    else:
        assert expected == "7"
        context.instance.add_run_tags.assert_called_once_with(
            context.run.run_id, added_tags
        )


def test_the_copy_history_lookback_stays_inside_its_retention() -> None:
    """Tests that the row count reads less than copy_history's 14 days of
    retention, because asking for the boundary raises."""
    sql = (
        test_sftp_workbook._SQL_DIR
        / f"{test_sftp_workbook._RUN_ROW_COUNT_SCRIPT}.sql"
    ).read_text()
    (days,) = re.findall(r"DATEADD\(DAY, -(\d+),", sql)

    assert int(days) < 14


@pytest.mark.parametrize(
    ("run_id", "root_run_id"),
    [("first", None), ("retry", "first")],
    ids=["the first attempt", "a retry"],
)
def test_a_retry_writes_the_first_attempts_s3_object(
    run_id: str, root_run_id: str | None
) -> None:
    """Tests that the first attempt and its retry write the same S3 object.
    Snowflake's load history then skips the retry, so no row loads twice."""
    data_set = division.PartitionedDataSetDef(
        _constants.FINANCIAL_PLANNING, test_sftp_workbook._TABLE
    )
    context = mock.Mock()
    context.run.run_id = run_id
    context.run.root_run_id = root_run_id

    object_def = _sftp_workbook._run_object_def(context, data_set)

    assert str(object_def.path_relative_to_data_set) == "first.csv.gz"


def test_a_retry_whose_copy_was_skipped_counts_the_first_load(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a retry whose `COPY` Snowflake skipped passes. It counts
    the first load's rows in the copy history."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )
    csv_path = utils.write_data_frame_to_csv(
        _workbook_reader.read_sheet(workbook, workbook_helpers.SHEET),
        tmp_path / "rows.csv",
    )
    gzipped = utils.gzip_file_deterministically(csv_path)
    connection = test_sftp_workbook._Snowflake(
        [*workbook_helpers.COLUMNS, "_loaded_at", "_file_name"], 3
    )
    snowflake_resource = mock.MagicMock()
    snowflake_resource.get_connection.return_value.__enter__.return_value = (
        connection
    )
    sql_dir = tmp_path / "sql"
    sql_dir.mkdir()
    (sql_dir / f"create_table_{test_sftp_workbook._TABLE}.sql").write_text(
        "CREATE TABLE ...;"
    )
    shutil.copy(
        test_sftp_workbook._SQL_DIR
        / f"{test_sftp_workbook._RUN_ROW_COUNT_SCRIPT}.sql",
        sql_dir,
    )
    table_asset = _sftp_workbook.build_assets(test_sftp_workbook._SPEC)[-1]
    context = dagster.build_asset_context()

    with mock.patch.object(
        _sftp_workbook.sn_snowflake.Client,
        "_domain_sql_dir",
        new_callable=mock.PropertyMock,
        return_value=sql_dir,
    ), mock.patch.object(
        # A context built outside a job has no job name to tag the table with.
        _sftp_workbook.sn_snowflake.Client,
        "_tag_table",
    ), mock.patch.object(
        type(context), "run", new_callable=mock.PropertyMock
    ) as run:
        run.return_value = mock.Mock(run_id="retry", root_run_id="first")
        result = table_asset(
            context,
            s3_resource=mock.Mock(),
            snowflake=snowflake_resource,
            workbook_path=workbook,
            gzipped_path=gzipped,
        )

    assert isinstance(result, dagster.MaterializeResult)
    assert result.metadata == {
        "source_file": workbook_helpers.FILE_NAME,
        "source_rows": 3,
        "loaded_rows": 3,
    }
    assert len(connection.copies) == 1
    assert "FILES = ('first.csv.gz')" in connection.copies[0]
    assert any(
        "copy_history" in sql and "'first.csv.gz')" in sql
        for sql in connection.scripts
    )


def test_a_spec_that_keeps_the_row_number_loads_it(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that the CSV has the row number after the data columns. The
    load maps it by name to `_row_number`."""
    spec = _sftp_workbook.WorkbookSpec(
        table=test_sftp_workbook._TABLE,
        file_name=workbook_helpers.FILE_NAME,
        sheet_name=workbook_helpers.SHEET,
        columns=workbook_helpers.COLUMNS,
        keeps_row_number=True,
    )
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )
    gzipped_asset = _sftp_workbook.build_assets(spec)[1]
    context = dagster.build_asset_context()
    with mock.patch.object(
        _sftp_workbook, "_DOWNLOAD_ROOT", tmp_path / "downloads"
    ), mock.patch.object(
        type(context), "run", new_callable=mock.PropertyMock
    ) as run:
        run.return_value = mock.Mock(run_id="r1", root_run_id=None)
        outputs = list(
            cast(Iterator[Any], gzipped_asset(context, workbook_path=workbook))
        )

    gzipped = outputs[-1].value
    assert gzip.open(gzipped, "rt").read().splitlines() == [
        '"product","tariff_code","rate_in_pct","region","_row_number"',
        '"Fryer","8508110000","0.25","NA","5"',
        ',,"0.1","EU","6"',
        '"Vacuum","850811","0","NA","8"',
    ]


def test_a_spec_that_keeps_the_row_number_needs_its_table_column(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a table without `_row_number` fails before the COPY, so
    the loaded rows do not lose their row number."""
    spec = dataclasses.replace(test_sftp_workbook._SPEC, keeps_row_number=True)
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )
    gzipped = utils.gzip_file_deterministically(
        utils.write_data_frame_to_csv(
            _workbook_reader.read_sheet(workbook, workbook_helpers.SHEET),
            tmp_path / "rows.csv",
        )
    )
    connection = test_sftp_workbook._Snowflake(
        [*workbook_helpers.COLUMNS, "_loaded_at", "_file_name"], 3
    )
    snowflake_resource = mock.MagicMock()
    snowflake_resource.get_connection.return_value.__enter__.return_value = (
        connection
    )
    sql_dir = tmp_path / "sql"
    sql_dir.mkdir()
    (sql_dir / f"create_table_{test_sftp_workbook._TABLE}.sql").write_text(
        "CREATE TABLE ...;"
    )
    context = dagster.build_asset_context()
    with mock.patch.object(
        _sftp_workbook.sn_snowflake.Client,
        "_domain_sql_dir",
        new_callable=mock.PropertyMock,
        return_value=sql_dir,
    ), mock.patch.object(
        _sftp_workbook.sn_snowflake.Client, "_tag_table"
    ), mock.patch.object(
        type(context), "run", new_callable=mock.PropertyMock
    ) as run, pytest.raises(
        dagster.Failure, match=r"no column \['_row_number'\]"
    ):
        run.return_value = mock.Mock(run_id="r1", root_run_id=None)
        _sftp_workbook.build_assets(spec)[-1](
            context,
            s3_resource=mock.Mock(),
            snowflake=snowflake_resource,
            workbook_path=workbook,
            gzipped_path=gzipped,
        )

    assert not connection.copies
