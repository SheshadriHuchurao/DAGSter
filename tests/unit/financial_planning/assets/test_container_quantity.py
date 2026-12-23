# tests/unit/financial_planning/assets/test_container_quantity.py
"""In this module are tests for the module container quantity."""

# pylint: disable=R0801

import pathlib
import tempfile
from contextlib import contextmanager
from pathlib import PurePosixPath
from types import SimpleNamespace
from unittest import mock

import dagster
from sharkninja.common import division
from sharkninja.financial_planning.assets import container_quantity

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@contextmanager
def _with_run_tags(
    context: dagster.AssetExecutionContext, tags: dict[str, str]
):
    """Patch context.run so assets can read context.run.tags in direct invocation tests."""
    # AssetExecutionContext.run is a property that requires a real Dagster run.
    # For direct invocation unit tests, patch it to return an object with `.tags`.
    with mock.patch.object(
        type(context), "run", new_callable=mock.PropertyMock
    ) as run_prop:
        run_prop.return_value = SimpleNamespace(tags=tags)
        yield


def test_container_quantity_local() -> None:
    """Tests the asset Container Quantity local."""
    context = dagster.build_asset_context(partition_key="2025-10-01")

    # Mock SFTP resource
    sftp_resource = mock.Mock()

    tags = {
        "container_qty_source_file": "America Landed Cost Assumptions.xlsx"
    }

    with _with_run_tags(context, tags), mock.patch(
        "sharkninja.financial_planning.assets.container_quantity.utils.download_file_from_sftp"
    ) as mock_download:
        result = container_quantity.container_quantity_local(
            context, sftp_resource
        )

    # Asset returns None
    assert result is None

    mock_download.assert_called_once()
    _args, kwargs = mock_download.call_args

    assert kwargs["context"] is context

    # The asset constructs a POSIX remote path with keyword args
    assert str(kwargs["sftp_file_path"]).replace("\\", "/") == str(
        PurePosixPath(
            "/Finance_FP&O_for_Data_Team/America Landed Cost Assumptions.xlsx"
        )
    ).replace("\\", "/")
    assert kwargs["sftp_resource"] is sftp_resource
    assert kwargs["download_dir"] == container_quantity._DOWNLOAD_DIR


def test_container_quantity_gzipped() -> None:
    """Tests the asset container_quantity gzipped."""
    context = dagster.build_asset_context(partition_key="2025-10-01")

    tags = {
        "container_qty_source_file": "America Landed Cost Assumptions.xlsx"
    }

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        # Make the expected local Excel file exist so the asset doesn't early-return
        source_path = tmp_dir / tags["container_qty_source_file"]
        source_path.write_bytes(b"dummy")

        expected_csv_path = source_path.with_suffix(division.COMPRESSED_CSV)

        df_in = mock.MagicMock(name="df_in")
        df_dropped = mock.MagicMock(name="df_dropped")
        df_renamed = mock.MagicMock(name="df_renamed")

        df_renamed.to_csv.return_value = None

        with _with_run_tags(context, tags), mock.patch.object(
            container_quantity, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.financial_planning.assets.container_quantity.pd.read_excel",
            return_value=df_in,
        ) as mock_read_excel, mock.patch(
            "sharkninja.financial_planning.assets.container_quantity."
            "_utils.drop_first_blank_column",
            return_value=df_dropped,
        ) as mock_drop:
            df_dropped.rename.return_value = df_renamed

            # Asset returns None (do NOT Path(None))
            assert (
                container_quantity.container_quantity_gzipped(context) is None
            )

        mock_read_excel.assert_called_once()
        args, kwargs = mock_read_excel.call_args
        assert len(args) >= 1
        in_path = args[0]
        assert isinstance(in_path, (str, pathlib.Path))
        assert pathlib.Path(in_path) == source_path
        assert kwargs.get("sheet_name") == "Container Qty"

        mock_drop.assert_called_once_with(df_in)
        df_dropped.rename.assert_called_once()

        df_renamed.to_csv.assert_called_once()
        args, kwargs = df_renamed.to_csv.call_args
        assert len(args) >= 1
        out_path = args[0]
        assert isinstance(out_path, (str, pathlib.Path))
        assert pathlib.Path(out_path) == expected_csv_path
        assert kwargs.get("index") is False
        assert kwargs.get("compression") == "gzip"


def test_copy_container_quantity_s3_bucket() -> None:
    """Tests the asset container_quantity s3_bucket."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    s3_resource = mock.Mock()

    tags = {
        "container_qty_source_file": "America Landed Cost Assumptions.xlsx"
    }

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        # Create the expected gzipped CSV file
        source_path = tmp_dir / tags["container_qty_source_file"]
        source_path.write_bytes(b"dummy")
        gz_path = source_path.with_suffix(division.COMPRESSED_CSV)
        gz_path.write_bytes(b"gz")

        with _with_run_tags(context, tags), mock.patch.object(
            container_quantity, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.financial_planning.assets.container_quantity.utils.upload_file_to_s3"
        ) as mock_upload:
            result = container_quantity.copy_container_quantity_s3_bucket(
                context, s3_resource
            )

        assert result is None
        mock_upload.assert_called_once()
        # upload_file_to_s3(s3_resource, s3_dir_path, local_path)
        assert mock_upload.call_args[0][0] == s3_resource
        assert mock_upload.call_args[0][2] == gz_path


def test_load_container_quantity_snowflake_table() -> None:
    """Tests the asset container_quantity snowflake table."""
    context = dagster.build_asset_context(partition_key="2025-10-01")
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )

    tags = {
        "container_qty_source_file": "America Landed Cost Assumptions.xlsx"
    }

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = pathlib.Path(td)

        # This file name drives gz_name in the asset
        source_path = tmp_dir / tags["container_qty_source_file"]
        source_path.write_bytes(b"dummy")
        expected_gz_name = source_path.with_suffix(
            division.COMPRESSED_CSV
        ).name

        with _with_run_tags(context, tags), mock.patch.object(
            container_quantity, "_DOWNLOAD_DIR", tmp_dir
        ), mock.patch(
            "sharkninja.financial_planning.assets.container_quantity.sn_snowflake.Client"
        ) as mock_client:
            client_instance = mock_client.return_value

            result = (
                container_quantity.load_container_quantity_snowflake_table(
                    context, s3_resource, snowflake_resource
                )
            )

        assert result is None

    snowflake_resource.get_connection.assert_called_once_with()

    mock_client.assert_called_once_with(
        context.log,
        s3_resource,
        container_quantity.DATA_SET_DEF,
        connection,
    )

    # client_instance.create_table_declare_schema.assert_called_once_with()

    # copy_file_into_table(dataset_name, partition_def)
    client_instance.copy_file_into_table.assert_called_once()
    args, _kwargs = client_instance.copy_file_into_table.call_args
    assert args[0] == expected_gz_name
    assert getattr(args[1], "path_relative_to_data_set") == expected_gz_name
