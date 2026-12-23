"""Tests for the module `_common`."""

import io
import pathlib
from unittest import mock

import pytest

from sharkninja.common import division
from sharkninja.retailer_pos_returns import _constants
from sharkninja.retailer_pos_returns.assets import _common


@pytest.mark.parametrize(
    ("file_name", "expected_path_tail"),
    [
        ("Deduction Notice.xlsx", "Deduction_Notice.csv.gz"),
        ("a_plain.csv", "a_plain.csv.gz"),
    ],
)
def test_file_partition_def_sets_file_paths(
    file_name: str, expected_path_tail: str
) -> None:
    """Tests that the file partition definition sets the correct file paths."""
    data_set_def = division.PartitionedDataSetDef(
        division.DomainName("retailer_pos_returns"), "costco_us_notices"
    )
    partition_def = _common.FilePartitionDef(
        data_set_def=data_set_def, file_name=file_name
    )
    expected_relative_path = pathlib.Path(expected_path_tail)
    assert partition_def.path_relative_to_data_set == expected_relative_path
    assert partition_def.path == data_set_def.path / expected_relative_path


def test_download_file_uses_partition_and_download_directory() -> None:
    """The partition key selects the remote file path."""
    context = mock.Mock()
    context.partition_key = "26-4.xlsx"
    sftp_resource = mock.Mock()
    sftp_dir = pathlib.Path("/remote/costco")
    download_dir = pathlib.Path("/tmp/costco")

    with mock.patch.object(
        _common.utils,
        "download_file_from_sftp",
        return_value=download_dir / "26-4.xlsx",
    ) as download_mock:
        result = _common.download_file(
            context, sftp_resource, sftp_dir, download_dir
        )

    assert result == download_dir / "26-4.xlsx"
    download_mock.assert_called_once_with(
        context, sftp_dir / "26-4.xlsx", sftp_resource, download_dir
    )


def test_copy_partition_to_snowflake_uploads_and_copies_partition() -> None:
    """The pipeline uploads a partition to S3 before Snowflake copies it."""
    context = mock.Mock()
    context.partition_key = "26-5.xlsx"
    s3_resource = mock.Mock()
    snowflake = mock.MagicMock()
    file_stream = io.BytesIO(b"compressed csv")

    with (
        mock.patch.object(_common.sn_snowflake, "Client") as client_class,
        mock.patch.object(_common.utils, "upload_to_s3") as upload_mock,
    ):
        _common.copy_partition_to_snowflake(
            context, s3_resource, snowflake, "costco_ca_items", file_stream
        )

    client = client_class.return_value
    client.create_table_declare_schema.assert_called_once_with()
    client.copy_partitions_into_table.assert_called_once()
    copied_partition = client.copy_partitions_into_table.call_args.args[0][0]
    assert copied_partition.file_name == "26-5.xlsx"
    assert (
        str(copied_partition.data_set_def.data_set_name) == "costco_ca_items"
    )
    assert copied_partition.data_set_def.domain_name == _constants.DOMAIN
    upload_mock.assert_called_once_with(
        s3_resource, copied_partition, file_stream
    )
    client_class.assert_called_once_with(
        context.log,
        s3_resource,
        copied_partition.data_set_def,
        snowflake.get_connection.return_value.__enter__.return_value,
    )
