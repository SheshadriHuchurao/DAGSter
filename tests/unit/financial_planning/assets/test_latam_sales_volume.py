"""In this module are tests for the module latam sales volume."""

# pylint: disable=R0801

import pathlib
import posixpath
import tempfile
from contextlib import contextmanager
from pathlib import PurePosixPath
from types import SimpleNamespace
from unittest import mock

import openpyxl
import pandas as pd
import pytest

import dagster
from sharkninja.common import division
from sharkninja.financial_planning.assets import latam_sales_volume

# It is fine for tests to access protected members.
# pylint: disable=protected-access

TAG_KEY = "latam_sales_source_file"


@contextmanager
def _with_run_tags(
    context: dagster.AssetExecutionContext, tags: dict[str, str]
):
    """Patch context.run so assets can read context.run.tags in direct invocation tests."""
    with mock.patch.object(
        type(context), "run", new_callable=mock.PropertyMock
    ) as run_prop:
        run_prop.return_value = SimpleNamespace(tags=tags)
        yield


def test_latam_sales_volume_local() -> None:
    """Tests the asset `latam_sales_volume_local` downloads the expected file."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    source_file = "LATAM Sales Volume 2025.xlsx"
    tags = {TAG_KEY: source_file}

    sftp_resource = mock.Mock()

    with _with_run_tags(context, tags), mock.patch(
        "sharkninja.financial_planning.assets.latam_sales_volume.utils.download_file_from_sftp"
    ) as mock_download:
        result = latam_sales_volume.latam_sales_volume_local(
            context, sftp_resource
        )

    assert result is None
    mock_download.assert_called_once()

    _args, kwargs = mock_download.call_args
    assert kwargs["context"] is context
    assert kwargs["sftp_resource"] is sftp_resource
    assert kwargs["download_dir"] == latam_sales_volume._DOWNLOAD_DIR

    expected_remote = PurePosixPath(
        posixpath.join(str(latam_sales_volume.SFTP_DIRECTORY), source_file)
    ).as_posix()
    assert str(kwargs["sftp_file_path"]).replace("\\", "/") == str(
        PurePosixPath(expected_remote)
    ).replace("\\", "/")


def test_latam_sales_volume_gzipped(tmp_path: pathlib.Path) -> None:
    """Tests the asset `latam_sales_volume_gzipped` writes a gzipped CSV."""
    result = _run_gzipped(_sheet(), tmp_path)
    assert result == (tmp_path / "LATAM Sales Volume 2025").with_suffix(
        division.COMPRESSED_CSV
    )
    written = pd.read_csv(result, dtype=str)
    assert list(written.columns) == list(
        latam_sales_volume._COLUMN_NAMES.values()
    )
    assert written.loc[0, "mexico_tag"] == "1"
    assert written.loc[0, "jan"] == "1.000000"


def test_an_extra_sheet_column_is_not_written(tmp_path: pathlib.Path) -> None:
    """Tests that a column outside the declared ones is absent from the CSV."""
    frame = _sheet()
    frame["Notes"] = "x"
    written = pd.read_csv(_run_gzipped(frame, tmp_path))
    assert "notes" not in written.columns


def test_a_value_that_is_not_a_number_fails(tmp_path: pathlib.Path) -> None:
    """Tests that a text cell in a month column fails and names the cell.
    A blank cell does not fail."""
    with pytest.raises(dagster.Failure, match=r"jan\[5\]='n/a'"):
        _run_gzipped(_sheet(jan="n/a"), tmp_path)
    _run_gzipped(_sheet(jan=None), tmp_path)


def test_two_headers_for_one_column_fail(tmp_path: pathlib.Path) -> None:
    """Tests that `Jan` and `JAN` fail the run and name the column."""
    frame = _sheet()
    frame["JAN"] = "2"
    with pytest.raises(dagster.Failure, match=r"repeats the column \['jan'\]"):
        _run_gzipped(frame, tmp_path)


def test_two_identical_headers_in_a_workbook_fail(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that two `Jan` headers in a real workbook fail the run."""
    source_file = "LATAM Sales Volume 2025.xlsx"
    headers = [h.title() for h in latam_sales_volume._COLUMN_NAMES]
    sheet = openpyxl.Workbook().active
    sheet.title = "Sheet1"
    sheet.append(["title"])
    sheet.append([])
    sheet.append([])
    sheet.append([None, *headers, "Jan"])
    sheet.append([None, "AD150", "No", *["1"] * (len(headers) - 2), "2"])
    sheet.parent.save(tmp_path / source_file)
    context = dagster.build_asset_context(partition_key="2025-10-01")
    with _with_run_tags(context, {TAG_KEY: source_file}), mock.patch.object(
        latam_sales_volume, "_DOWNLOAD_DIR", tmp_path
    ), pytest.raises(dagster.Failure, match=r"repeats the column \['jan'\]"):
        latam_sales_volume.latam_sales_volume_gzipped(context)


def test_a_header_named_like_a_pandas_copy_is_ignored(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a delivered `Jan.1` header is an extra column, not a
    repeat of `Jan`."""
    frame = _sheet()
    frame["Jan.1"] = "x"
    written = pd.read_csv(_run_gzipped(frame, tmp_path))
    assert written.loc[0, "jan"] == 1


def test_a_sheet_without_data_rows_fails(tmp_path: pathlib.Path) -> None:
    """Tests that a sheet with only blank declared columns writes no file."""
    blank = _sheet(
        **{c: None for c in latam_sales_volume._COLUMN_NAMES.values()}
    )
    with pytest.raises(dagster.Failure, match="has no data rows"):
        _run_gzipped(blank, tmp_path)


def test_an_excel_error_cell_fails(tmp_path: pathlib.Path) -> None:
    """Tests that an Excel error in a declared column fails the run."""
    with pytest.raises(dagster.Failure, match="D5"):
        _run_gzipped(_sheet(), tmp_path, unreadable=["D5"])


def test_an_excel_error_under_a_two_word_header_fails(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that an Excel error under `Full Year` fails the run."""
    source_file = "LATAM Sales Volume 2025.xlsx"
    sheet = openpyxl.Workbook().active
    sheet.title = "Sheet1"
    sheet.append(["title"])
    sheet.append([])
    sheet.append([])
    sheet.append([None, "SKU", "Full Year"])
    sheet.append([None, "AD150", "#REF!"])
    sheet.parent.save(tmp_path / source_file)
    context = dagster.build_asset_context(partition_key="2025-10-01")
    with _with_run_tags(context, {TAG_KEY: source_file}), mock.patch.object(
        latam_sales_volume, "_DOWNLOAD_DIR", tmp_path
    ), pytest.raises(dagster.Failure, match="C5"):
        latam_sales_volume.latam_sales_volume_gzipped(context)


def test_an_extra_column_named_like_a_declared_one_is_ignored(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that an extra `Full_Year` column does not duplicate `full_year`."""
    frame = _sheet()
    frame["Full_Year"] = "x"
    written = pd.read_csv(_run_gzipped(frame, tmp_path))
    assert written.loc[0, "full_year"] == 1


def test_a_row_blank_in_the_declared_columns_is_not_written(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a row with only an extra column is absent from the CSV."""
    frame = pd.concat(
        [_sheet(), pd.DataFrame([{"Notes": "x"}])], ignore_index=True
    )
    assert len(pd.read_csv(_run_gzipped(frame, tmp_path))) == 1


def test_a_missing_file_fails(tmp_path: pathlib.Path) -> None:
    """Tests that a file that is not there fails instead of reading nothing."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    with _with_run_tags(context, {TAG_KEY: "gone.xlsx"}), mock.patch.object(
        latam_sales_volume, "_DOWNLOAD_DIR", tmp_path
    ), pytest.raises(dagster.Failure, match="No file found"):
        latam_sales_volume.latam_sales_volume_gzipped(context)


def test_a_sheet_without_a_declared_column_fails() -> None:
    """Tests that a missing column fails the run, so no NULL loads. An extra
    column does not fail the run."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    source_file = "LATAM Sales Volume 2025.xlsx"
    header = [
        None,
        *(name.title() for name in latam_sales_volume._COLUMN_NAMES),
        "Notes",
    ]
    header.remove("Mexico Tag")

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)
        (tmp_dir / source_file).write_bytes(b"dummy")
        with _with_run_tags(
            context, {TAG_KEY: source_file}
        ), mock.patch.object(
            latam_sales_volume, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch.object(
            latam_sales_volume._workbook_reader,
            "unreadable_cells",
            return_value=[],
        ), mock.patch.object(
            latam_sales_volume.pd,
            "read_excel",
            return_value=latam_sales_volume.pd.DataFrame(
                [
                    header,
                    [None, "AD150", *([1] * 13), None, 2027, "Budget", "x"],
                ]
            ),
        ), pytest.raises(
            dagster.Failure, match=r"has no column \['mexico_tag'\]"
        ):
            latam_sales_volume.latam_sales_volume_gzipped(context)


def test_copy_latam_sales_s3_bucket() -> None:
    """Tests the asset `copy_latam_sales_s3_bucket` uploads the gzipped file."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    source_file = "LATAM Sales Volume 2025.xlsx"
    tags = {TAG_KEY: source_file}

    s3_resource = mock.Mock()

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        source_path = tmp_dir / source_file
        source_path.write_bytes(b"dummy")
        gz_path = source_path.with_suffix(division.COMPRESSED_CSV)
        gz_path.write_bytes(b"gz")

        with _with_run_tags(context, tags), mock.patch.object(
            latam_sales_volume, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.financial_planning.assets.latam_sales_volume.utils.upload_file_to_s3"
        ) as mock_upload:
            result = latam_sales_volume.copy_latam_sales_s3_bucket(
                context, s3_resource
            )

        assert result is None
        mock_upload.assert_called_once()

        # upload_file_to_s3(s3_resource, s3_dir_path, local_path)
        assert mock_upload.call_args[0][0] == s3_resource
        assert mock_upload.call_args[0][2] == gz_path


def test_load_latam_sales_snowflake_table() -> None:
    """Tests the asset `load_latam_sales_snowflake_table` loads from S3 into Snowflake."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    source_file = "LATAM Sales Volume 2025.xlsx"
    tags = {TAG_KEY: source_file}

    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        source_path = tmp_dir / source_file
        source_path.write_bytes(b"dummy")
        expected_gz_name = source_path.with_suffix(
            division.COMPRESSED_CSV
        ).name

        with _with_run_tags(context, tags), mock.patch.object(
            latam_sales_volume, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.financial_planning.assets.latam_sales_volume.sn_snowflake.Client"
        ) as mock_client:
            client_instance = mock_client.return_value
            client_instance.missing_columns.return_value = []

            result = latam_sales_volume.load_latam_sales_snowflake_table(
                context, s3_resource, snowflake_resource
            )

        assert result is None

    snowflake_resource.get_connection.assert_called_once_with()

    mock_client.assert_called_once_with(
        context.log,
        s3_resource,
        latam_sales_volume.DATA_SET_DEF,
        connection,
    )

    client_instance.create_table_declare_schema.assert_called_once_with()

    # copy_file_into_table(table_name, partition_def)
    client_instance.copy_file_into_table.assert_called_once()
    args, _kwargs = client_instance.copy_file_into_table.call_args
    assert args[0] == expected_gz_name
    assert getattr(args[1], "path_relative_to_data_set") == expected_gz_name


def test_a_table_without_a_declared_column_fails_the_load() -> None:
    """Tests that a table that lacks a column fails before the COPY."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    snowflake_resource = mock.MagicMock()
    with _with_run_tags(
        context, {TAG_KEY: "LATAM Sales Volume 2025.xlsx"}
    ), mock.patch(
        "sharkninja.financial_planning.assets.latam_sales_volume.sn_snowflake.Client"
    ) as mock_client:
        client_instance = mock_client.return_value
        client_instance.missing_columns.return_value = ["mexico_tag"]
        with pytest.raises(dagster.Failure, match="has no column.*mexico_tag"):
            latam_sales_volume.load_latam_sales_snowflake_table(
                context, mock.Mock(), snowflake_resource
            )
    client_instance.copy_file_into_table.assert_not_called()


def _run_gzipped(
    frame: pd.DataFrame,
    tmp_dir: pathlib.Path,
    unreadable: list[str] | None = None,
) -> pathlib.Path:
    """Runs `latam_sales_volume_gzipped` on a sheet that `read_excel` returns."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    source_file = "LATAM Sales Volume 2025.xlsx"
    (tmp_dir / source_file).write_bytes(b"dummy")
    with _with_run_tags(context, {TAG_KEY: source_file}), mock.patch.object(
        latam_sales_volume, "_DOWNLOAD_DIR", tmp_dir
    ), mock.patch.object(
        latam_sales_volume.pd,
        "read_excel",
        # `header=None` returns the header row as the first data row.
        return_value=pd.DataFrame(
            [list(frame.columns), *frame.astype(object).values.tolist()]
        ),
    ) as read_excel, mock.patch.object(
        latam_sales_volume._workbook_reader,
        "unreadable_cells",
        return_value=unreadable or [],
    ):
        result = latam_sales_volume.latam_sales_volume_gzipped(context)
    assert read_excel.call_args.args[0] == tmp_dir / source_file
    assert read_excel.call_args.kwargs["keep_default_na"] is False
    return pathlib.Path(str(result))


def _sheet(**overrides: str | None) -> pd.DataFrame:
    """One data row, all text, under the sheet headers after a blank column."""
    row: dict[str, str | None] = {
        column: "1" for column in latam_sales_volume._COLUMN_NAMES.values()
    }
    row.update({"sku": "AD150", "purpose": "Budget", **overrides})
    headers = {
        column: header.title()
        for header, column in latam_sales_volume._COLUMN_NAMES.items()
    }
    return pd.DataFrame(
        [
            {
                "": None,
                **{headers[column]: value for column, value in row.items()},
            }
        ]
    )
