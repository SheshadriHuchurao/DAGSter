"""In this module are tests for the module na retail sales volume."""

# pylint: disable=R0801

import pathlib
import posixpath
import tempfile
from contextlib import contextmanager
from pathlib import PurePosixPath
from types import SimpleNamespace
from unittest import mock

import dagster
from sharkninja.common import division
from sharkninja.financial_planning.assets import na_retail_sales_volume

# It is fine for tests to access protected members.
# pylint: disable=protected-access

TAG_KEY = "na_retail_sales_source_file"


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


def test_na_retail_sales_volume_local() -> None:
    """Tests the asset `na_retail_sales_volume_local` downloads the expected file."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    source_file = "NA Retail Sales Volume 2025.xlsx"
    tags = {TAG_KEY: source_file}

    sftp_resource = mock.Mock()

    with _with_run_tags(context, tags), mock.patch(
        "sharkninja.financial_planning.assets.na_retail_sales_volume.utils.download_file_from_sftp"
    ) as mock_download:
        result = na_retail_sales_volume.na_retail_sales_volume_local(
            context, sftp_resource
        )

    assert result is None
    mock_download.assert_called_once()

    _args, kwargs = mock_download.call_args
    assert kwargs["context"] is context
    assert kwargs["sftp_resource"] is sftp_resource
    assert kwargs["download_dir"] == na_retail_sales_volume._DOWNLOAD_DIR

    expected_remote = PurePosixPath(
        posixpath.join(str(na_retail_sales_volume.SFTP_DIRECTORY), source_file)
    ).as_posix()
    assert str(kwargs["sftp_file_path"]).replace("\\", "/") == str(
        PurePosixPath(expected_remote)
    ).replace("\\", "/")


def test_na_retail_sales_volume_gzipped() -> None:
    """Tests the asset `na_retail_sales_volume_gzipped` writes a gzipped CSV."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    source_file = "NA Retail Sales Volume 2025.xlsx"
    tags = {TAG_KEY: source_file}

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        # Make the expected local Excel file exist so the asset doesn't early-return
        source_path = tmp_dir / source_file
        source_path.write_bytes(b"dummy")

        expected_csv_path = source_path.with_suffix(division.COMPRESSED_CSV)

        df_in = mock.MagicMock(name="df_in")
        df_renamed = mock.MagicMock(name="df_renamed")
        df_renamed.to_csv.return_value = None
        df_in.rename.return_value = df_renamed

        with _with_run_tags(context, tags), mock.patch.object(
            na_retail_sales_volume, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.financial_planning.assets.na_retail_sales_volume.pd.read_excel",
            return_value=df_in,
        ) as mock_read_excel:
            result = na_retail_sales_volume.na_retail_sales_volume_gzipped(
                context
            )

        assert isinstance(result, (str, pathlib.Path))
        assert pathlib.Path(result) == expected_csv_path

        mock_read_excel.assert_called_once()
        args, kwargs = mock_read_excel.call_args
        assert pathlib.Path(args[0]) == source_path
        assert kwargs.get("sheet_name") in (None, "Sheet1")

        df_in.rename.assert_called_once()

        df_renamed.to_csv.assert_called_once()
        args, kwargs = df_renamed.to_csv.call_args
        assert pathlib.Path(args[0]) == expected_csv_path
        assert kwargs.get("index") in (None, False)
        assert kwargs.get("compression") in (None, "gzip")


def test_copy_na_retail_sales_s3_bucket() -> None:
    """Tests the asset `copy_na_retail_sales_s3_bucket` uploads the gzipped file."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    source_file = "NA Retail Sales Volume 2025.xlsx"
    tags = {TAG_KEY: source_file}

    s3_resource = mock.Mock()

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        # Create the expected gzipped CSV file
        source_path = tmp_dir / source_file
        source_path.write_bytes(b"dummy")
        gz_path = source_path.with_suffix(division.COMPRESSED_CSV)
        gz_path.write_bytes(b"gz")

        with _with_run_tags(context, tags), mock.patch.object(
            na_retail_sales_volume, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.financial_planning.assets.na_retail_sales_volume.utils.upload_file_to_s3"
        ) as mock_upload:
            result = na_retail_sales_volume.copy_na_retail_sales_s3_bucket(
                context, s3_resource
            )

        assert result is None
        mock_upload.assert_called_once()

        # upload_file_to_s3(s3_resource, s3_dir_path, local_path)
        assert mock_upload.call_args[0][0] == s3_resource
        assert mock_upload.call_args[0][2] == gz_path


def test_load_na_retail_sales_snowflake_table() -> None:
    """Tests the asset `load_na_retail_sales_snowflake_table` loads from S3 into Snowflake."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    source_file = "NA Retail Sales Volume 2025.xlsx"
    tags = {TAG_KEY: source_file}

    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        # This file name drives gz_name in the asset
        source_path = tmp_dir / source_file
        source_path.write_bytes(b"dummy")
        expected_gz_name = source_path.with_suffix(
            division.COMPRESSED_CSV
        ).name

        with _with_run_tags(context, tags), mock.patch.object(
            na_retail_sales_volume, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.financial_planning.assets.na_retail_sales_volume.sn_snowflake.Client"
        ) as mock_client:
            client_instance = mock_client.return_value
            result = (
                na_retail_sales_volume.load_na_retail_sales_snowflake_table(
                    context, s3_resource, snowflake_resource
                )
            )

        assert result is None

    snowflake_resource.get_connection.assert_called_once_with()

    mock_client.assert_called_once_with(
        context.log,
        s3_resource,
        na_retail_sales_volume.DATA_SET_DEF,
        connection,
    )

    client_instance.create_table_declare_schema.assert_called_once_with()

    client_instance.copy_file_into_table.assert_called_once()
    args, _kwargs = client_instance.copy_file_into_table.call_args
    assert args[0] == expected_gz_name
    assert getattr(args[1], "path_relative_to_data_set") == expected_gz_name
