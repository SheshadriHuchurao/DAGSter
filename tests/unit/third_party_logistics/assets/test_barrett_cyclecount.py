"""In this module are tests for the module `barrett_cyclecount`."""

import pathlib
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import barrett_cyclecount

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_MODULE = "sharkninja.third_party_logistics.assets.barrett_cyclecount"


def test_barrett_cyclecount_local_downloads_every_listed_workbook() -> None:
    """Tests the asset `barrett_cyclecount_local`."""
    context = dagster.build_asset_context()
    sftp_resource = mock.Mock()
    attributes = [
        mock.Mock(filename="b.xlsx"),
        mock.Mock(filename="a.xlsx"),
    ]
    with mock.patch(
        f"{_MODULE}.sftp.list_attr_tolerating_missing_directory",
        return_value=attributes,
    ) as mock_list, mock.patch(
        f"{_MODULE}.utils.download_files_from_sftp",
        side_effect=lambda _context, paths, _resource, directory: [
            directory / path.name for path in paths
        ],
    ) as mock_download:
        result = barrett_cyclecount.barrett_cyclecount_local(
            context, sftp_resource
        )

    mock_list.assert_called_once_with(
        context.log,
        sftp_resource,
        barrett_cyclecount.INITIAL_SFTP_DIRECTORY,
        name_pattern=_constants.BARRETT_CYCLECOUNT_FILE_PATTERN,
        minimum_age_seconds=_constants.BARRETT_CYCLECOUNT_MINIMUM_AGE,
    )
    # Sorted by file name, not in the order the server happened to list
    # them, so a run's logs and the CSV's row order are reproducible.
    run_dir = barrett_cyclecount._DOWNLOAD_DIR / context.run_id
    assert result == [run_dir / "a.xlsx", run_dir / "b.xlsx"]
    # One call for the whole batch, not one connection per workbook.
    mock_download.assert_called_once_with(
        context,
        [
            barrett_cyclecount.INITIAL_SFTP_DIRECTORY / "a.xlsx",
            barrett_cyclecount.INITIAL_SFTP_DIRECTORY / "b.xlsx",
        ],
        sftp_resource,
        # Scoped to the run, so two overlapping runs cannot read each
        # other's half-written workbooks.
        run_dir,
    )


def test_barrett_cyclecount_local_returns_nothing_for_an_empty_directory() -> (
    None
):
    """Tests that an empty (or missing) directory yields no downloads.

    Failing belongs downstream, where "no rows" is judged, rather than
    here, where an empty listing is a legitimate transient state.
    """
    context = dagster.build_asset_context()
    with mock.patch(
        f"{_MODULE}.sftp.list_attr_tolerating_missing_directory",
        return_value=[],
    ), mock.patch(
        f"{_MODULE}.utils.download_files_from_sftp", return_value=[]
    ) as mock_download:
        result = barrett_cyclecount.barrett_cyclecount_local(
            context, mock.Mock()
        )

    assert not result
    assert not mock_download.call_args.args[1]


def test_barrett_cyclecount_csv_writes_the_read_rows() -> None:
    """Tests the asset `barrett_cyclecount_csv`."""
    context = dagster.build_asset_context()
    workbook_paths = [pathlib.Path("./tmp_barrett_cyclecount/a.xlsx")]
    data_frame = pd.DataFrame(
        {"wms_item": ["a"], "_raw_filename": ["a.xlsx"], "_row_number": [0]}
    )
    expected_path = (
        barrett_cyclecount._DOWNLOAD_DIR
        / context.run_id
        / barrett_cyclecount._CSV_FILE_NAME
    )
    with mock.patch(
        f"{_MODULE}.utils.read_excel_sheets", return_value=data_frame
    ) as mock_read, mock.patch(
        f"{_MODULE}.utils.write_data_frame_to_csv", return_value=expected_path
    ) as mock_write:
        result = barrett_cyclecount.barrett_cyclecount_csv(
            context, workbook_paths
        )

    mock_read.assert_called_once_with(
        context.log,
        workbook_paths,
        sheet_name=_constants.BARRETT_CYCLECOUNT_SHEET_NAME,
        header_line=_constants.BARRETT_CYCLECOUNT_HEADER_LINE,
    )
    mock_write.assert_called_once_with(data_frame, expected_path)
    assert result == expected_path


def test_barrett_cyclecount_csv_gzips_to_the_name_the_copy_into_names() -> (
    None
):
    """Tests that the CSV name gzips to the file the `COPY INTO` loads.

    `barrett_cyclecount_snowflake_table` names `DATA_SET_DEF.path.name` in
    its `FILES = (...)`, and `upload_file_to_s3` uses `DATA_SET_DEF.path` as
    the S3 key, so the gzipped local name has to agree with both.
    """
    gzipped_name = f"{barrett_cyclecount._CSV_FILE_NAME}.gz"

    assert gzipped_name == barrett_cyclecount.DATA_SET_DEF.path.name


def test_barrett_cyclecount_csv_raises_when_no_workbook_has_the_sheet() -> (
    None
):
    """Tests that an empty read fails the run.

    The folder always holds at least one conforming workbook and nothing in
    this pipeline can remove one, so an empty read means the feed changed -
    most likely the sheet was renamed, which no file-name or file-count
    check can detect. Raising here leaves the Snowflake table as the last
    good run wrote it, because it is only replaced downstream.
    """
    context = dagster.build_asset_context()
    with mock.patch(
        f"{_MODULE}.utils.read_excel_sheets", return_value=pd.DataFrame()
    ), mock.patch(
        f"{_MODULE}.utils.write_data_frame_to_csv"
    ) as mock_write, pytest.raises(
        ValueError, match='has a "CC Report" sheet with rows'
    ):
        barrett_cyclecount.barrett_cyclecount_csv(
            context, [pathlib.Path("./tmp_barrett_cyclecount/legacy.xlsx")]
        )

    mock_write.assert_not_called()


def test_barrett_cyclecount_gzipped() -> None:
    """Tests the asset `barrett_cyclecount_gzipped`."""
    uncompressed_path = pathlib.Path("./tmp_barrett_cyclecount/file.csv")
    gzipped_path = uncompressed_path.with_suffix(".csv.gz")
    with mock.patch(
        f"{_MODULE}.utils.gzip_file", return_value=gzipped_path
    ) as mock_gzip:
        result = barrett_cyclecount.barrett_cyclecount_gzipped(
            uncompressed_path
        )

    mock_gzip.assert_called_once_with(uncompressed_path)
    assert result == gzipped_path


def test_barrett_cyclecount_in_s3_bucket() -> None:
    """Tests the asset `barrett_cyclecount_in_s3_bucket`."""
    s3_resource = mock.Mock()
    gzipped_path = pathlib.Path("./tmp_barrett_cyclecount/file.csv.gz")
    with mock.patch(f"{_MODULE}.utils.upload_file_to_s3") as mock_upload:
        barrett_cyclecount.barrett_cyclecount_in_s3_bucket(
            s3_resource, gzipped_path
        )

    mock_upload.assert_called_once_with(
        s3_resource, barrett_cyclecount.DATA_SET_DEF, gzipped_path
    )


def test_barrett_cyclecount_snowflake_table_replaces_the_table() -> None:
    """Tests the asset `barrett_cyclecount_snowflake_table`.

    The order matters. The table is created first, because the copy maps the
    CSV's header onto its columns. The copy then appends - nothing archives
    the workbooks, so every run reads all of them - and the overwrite script
    last reduces the table to the newest snapshot, which is what makes the
    load a full replace. There is deliberately no `TRUNCATE`: see
    `overwrite_barrett_cyclecount.sql`.
    """
    context = dagster.build_asset_context()
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )
    gzipped_path = pathlib.Path("./tmp_barrett_cyclecount/file.csv.gz")
    with mock.patch(f"{_MODULE}.sn_snowflake.Client") as mock_client:
        client_instance = mock_client.return_value
        barrett_cyclecount.barrett_cyclecount_snowflake_table(
            context, s3_resource, snowflake_resource, gzipped_path
        )

    snowflake_resource.get_connection.assert_called_once_with()
    mock_client.assert_called_once_with(
        context.log,
        s3_resource,
        barrett_cyclecount.DATA_SET_DEF,
        connection,
    )
    assert client_instance.mock_calls == [
        mock.call.create_table_declare_schema(),
        mock.call.copy_file_into_table(
            barrett_cyclecount.DATA_SET_DEF.path.name,
            local_file_path=gzipped_path,
        ),
        mock.call.execute_domain_script(
            "overwrite_barrett_cyclecount",
            {"table_name": "barrett_cyclecount"},
        ),
    ]


def test_barrett_cyclecount_snowflake_table_removes_the_run_directory() -> (
    None
):
    """Tests that a published run leaves no download directory behind.

    Each run downloads into its own subdirectory, so without this they
    accumulate one per run wherever runs share a file system.
    """
    context = dagster.build_asset_context()
    run_dir = barrett_cyclecount._DOWNLOAD_DIR / context.run_id
    run_dir.mkdir(parents=True)
    (run_dir / "workbook.xlsx").write_text("x", encoding="utf-8")
    snowflake_resource = mock.MagicMock()

    with mock.patch(f"{_MODULE}.sn_snowflake.Client"):
        barrett_cyclecount.barrett_cyclecount_snowflake_table(
            context,
            mock.Mock(),
            snowflake_resource,
            run_dir / "file.csv.gz",
        )

    assert not run_dir.exists()


def test_barrett_cyclecount_does_not_archive() -> None:
    """Tests that nothing in this module writes to the SFTP server.

    The inventory team browses `/barrett/CycleCount` by hand and the shared
    account has write access, so no path here may move, rename or delete a
    file in it. That is also what makes the full reload necessary, since the
    inbox never drains.
    """
    source = pathlib.Path(barrett_cyclecount.__file__).read_text(
        encoding="utf-8"
    )

    assert "sftp.archive" not in source
