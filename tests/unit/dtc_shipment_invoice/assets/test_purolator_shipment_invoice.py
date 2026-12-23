"""In this module are tests for the module Purolator Shipment Invoice."""

# pylint: disable=R0801

import pathlib
import tempfile
from contextlib import contextmanager
from pathlib import PurePosixPath
from types import SimpleNamespace
from unittest import mock

import dagster
from sharkninja.common import division
from sharkninja.dtc_shipment_invoice import _constants
from sharkninja.dtc_shipment_invoice.assets import purolator_shipment_invoice

# It is fine for tests to access protected members.
# pylint: disable=protected-access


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


def test_purolator_shipment_invoice_local() -> None:
    """Tests the asset Purolator Shipment Invoice local."""
    context = dagster.build_asset_context(partition_key="2025-10-01")

    sftp_resource = mock.Mock()

    tags = {"purolator_invoice_source_file": "INCSV20251001.csv"}

    with _with_run_tags(context, tags), mock.patch(
        "sharkninja.dtc_shipment_invoice.assets.purolator_shipment_invoice."
        "utils.download_file_from_sftp"
    ) as mock_download:
        result = purolator_shipment_invoice.purolator_shipment_invoice_local(
            context, sftp_resource
        )

    assert result is None

    mock_download.assert_called_once()
    _args, kwargs = mock_download.call_args

    assert kwargs["context"] is context

    assert str(kwargs["sftp_file_path"]).replace("\\", "/") == str(
        PurePosixPath("/SN_Purolator/INCSV20251001.csv")
    ).replace("\\", "/")
    assert kwargs["sftp_resource"] is sftp_resource
    assert kwargs["download_dir"] == purolator_shipment_invoice._DOWNLOAD_DIR


def test_purolator_shipment_invoice_gzipped() -> None:
    """Tests the asset purolator_shipment_invoice gzipped (CSV -> normalize headers -> gzip)."""
    context = dagster.build_asset_context(partition_key="2025-10-01")

    tags = {"purolator_invoice_source_file": "INCSV20251001.csv"}

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        source_path = tmp_dir / tags["purolator_invoice_source_file"]
        source_path.write_bytes(b"dummy")

        expected_csv_path = source_path.with_suffix(division.COMPRESSED_CSV)

        df_in = mock.MagicMock(name="df_in")
        # We assign to df.columns in the asset, so make df.columns support .astype(str) chain
        df_in.columns = mock.MagicMock(name="columns")

        df_in.to_csv.return_value = None

        with _with_run_tags(context, tags), mock.patch.object(
            purolator_shipment_invoice, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.dtc_shipment_invoice.assets.purolator_shipment_invoice.pd.read_csv",
            return_value=df_in,
        ) as mock_read_csv:
            assert (
                purolator_shipment_invoice.purolator_shipment_invoice_gzipped(
                    context
                )
                is None
            )

        # read_csv called with the source file path
        mock_read_csv.assert_called_once()
        args, _kwargs = mock_read_csv.call_args
        assert len(args) >= 1
        in_path = args[0]
        assert isinstance(in_path, (str, pathlib.Path))
        assert pathlib.Path(in_path) == source_path

        # output written as gzipped csv to expected path
        df_in.to_csv.assert_called_once()
        args, kwargs = df_in.to_csv.call_args
        assert len(args) >= 1
        out_path = args[0]
        assert isinstance(out_path, (str, pathlib.Path))
        assert pathlib.Path(out_path) == expected_csv_path
        assert kwargs.get("index") is False
        assert kwargs.get("compression") == "gzip"


def test_copy_purolator_shipment_invoice_s3_bucket() -> None:
    """Tests the asset purolator_shipment_invoice s3_bucket."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    s3_resource = mock.Mock()

    tags = {"purolator_invoice_source_file": "INCSV20251001.csv"}

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        source_path = tmp_dir / tags["purolator_invoice_source_file"]
        source_path.write_bytes(b"dummy")
        gz_path = source_path.with_suffix(division.COMPRESSED_CSV)
        gz_path.write_bytes(b"gz")

        with _with_run_tags(context, tags), mock.patch.object(
            purolator_shipment_invoice, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.dtc_shipment_invoice.assets.purolator_shipment_invoice."
            "utils.upload_file_to_s3"
        ) as mock_upload:
            result = purolator_shipment_invoice.copy_purolator_shipment_invoice_s3_bucket(
                context, s3_resource
            )

        assert result is None
        mock_upload.assert_called_once()

        assert mock_upload.call_args[0][0] == s3_resource
        assert mock_upload.call_args[0][2] == gz_path


def test_load_purolator_shipment_invoice_snowflake_table() -> None:
    """Tests the asset purolator_shipment_invoice snowflake table."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )

    tags = {"purolator_invoice_source_file": "INCSV20251001.csv"}

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        source_path = tmp_dir / tags["purolator_invoice_source_file"]
        source_path.write_bytes(b"dummy")
        expected_gz_name = source_path.with_suffix(
            division.COMPRESSED_CSV
        ).name

        with _with_run_tags(context, tags), mock.patch.object(
            purolator_shipment_invoice, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.dtc_shipment_invoice.assets.purolator_shipment_invoice.sn_snowflake.Client"
        ) as mock_client:
            client_instance = mock_client.return_value

            result = purolator_shipment_invoice.load_purolator_shipment_invoice_snowflake_table(
                context, s3_resource, snowflake_resource
            )

        assert result is None

    snowflake_resource.get_connection.assert_called_once_with()

    mock_client.assert_called_once_with(
        context.log,
        s3_resource,
        purolator_shipment_invoice.DATA_SET_DEF,
        connection,
    )

    client_instance.create_table_declare_schema.assert_called_once_with()

    client_instance.copy_file_into_table.assert_called_once()
    args, _kwargs = client_instance.copy_file_into_table.call_args
    assert args[0] == _constants.PUROLATOR_SHIPMENT_INVOICE
    assert getattr(args[1], "path_relative_to_data_set") == expected_gz_name
