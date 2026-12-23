"""In this module are tests for the module `barrett_inventory`."""

import pathlib
from typing import Final
from unittest import mock

import dagster
from sharkninja.common import division
from sharkninja.third_party_logistics.assets import barrett_inventory

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_barrett_inventory_archived() -> None:
    """Tests the asset `barrett_inventory_archived`."""
    context = dagster.build_asset_context(partition_key="2025-07-04")
    sftp_resource = mock.Mock()
    expected_path = (
        barrett_inventory._ARCHIVE_SFTP_DIRECTORY
        / "2350_InventorySync_2025-07-04.csv"
    )
    with mock.patch(
        "sharkninja.third_party_logistics.assets.barrett_inventory.sftp.archive"
    ) as mock_archive:
        mock_archive.return_value = expected_path
        result = barrett_inventory.barrett_inventory_archived(
            context, sftp_resource
        )
    mock_archive.assert_called_once_with(
        context.log,
        sftp_resource,
        "2350_InventorySync_2025-07-04.csv",
        barrett_inventory.INITIAL_SFTP_DIRECTORY,
        barrett_inventory._ARCHIVE_SFTP_DIRECTORY,
    )
    assert result == expected_path


def test_barrett_inventory_local() -> None:
    """Tests the asset `barrett_inventory_local`."""
    timestamp: Final = "20250922000758163"
    context = dagster.build_asset_context(partition_key=timestamp)
    sftp_resource = mock.Mock()
    archive_sftp_path = pathlib.Path(
        f"/archive/Barrett_Archive/2350_InventorySync_{timestamp}.csv"
    )
    downloaded_path = pathlib.Path(
        f"./tmp_barrett/2350_InventorySync_{timestamp}.csv"
    )
    with mock.patch(
        "sharkninja.third_party_logistics.assets.barrett_inventory.utils.download_file_from_sftp",
        return_value=downloaded_path,
    ) as mock_download:
        result = barrett_inventory.barrett_inventory_local(
            context, sftp_resource, archive_sftp_path
        )
    mock_download.assert_called_once_with(
        context,
        archive_sftp_path,
        sftp_resource,
        barrett_inventory._DOWNLOAD_DIR,
    )
    assert result == downloaded_path


def test_barrett_inventory_gzipped() -> None:
    """Tests the asset `barrett_inventory_gzipped`."""

    uncompressed_path = pathlib.Path("./tmp_barrett/file.csv")
    gzipped_path = uncompressed_path.with_suffix(".csv.gz")
    with mock.patch(
        "sharkninja.third_party_logistics.assets.barrett_inventory.utils.gzip_file",
        return_value=gzipped_path,
    ) as mock_gzip:
        result = barrett_inventory.barrett_inventory_gzipped(uncompressed_path)

    mock_gzip.assert_called_once_with(uncompressed_path)
    assert result == gzipped_path


def test_barrett_inventory_in_s3_bucket() -> None:
    """Tests the asset `barrett_inventory_in_s3_bucket`."""

    context = dagster.build_asset_context(partition_key="20250921000758229")
    s3_resource = mock.Mock()
    gzipped_path = pathlib.Path("./tmp_barrett/file.csv.gz")
    partition_def = mock.Mock()
    with mock.patch(
        "sharkninja.third_party_logistics.assets.barrett_inventory._build_partition_def",
        return_value=partition_def,
    ) as mock_build_partition, mock.patch(
        "sharkninja.third_party_logistics.assets.barrett_inventory.utils.upload_file_to_s3"
    ) as mock_upload:
        barrett_inventory.barrett_inventory_in_s3_bucket(
            context, s3_resource, gzipped_path
        )

    mock_build_partition.assert_called_once_with(context)
    mock_upload.assert_called_once_with(
        s3_resource, partition_def, gzipped_path
    )


def test_barrett_inventory_snowflake_table() -> None:
    """Tests the asset `barrett_inventory_snowflake_table`."""

    timestamp: Final = "20250918000758442"
    context = dagster.build_asset_context(partition_key=timestamp)
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )
    partition_def = mock.Mock()
    with mock.patch(
        "sharkninja.third_party_logistics.assets.barrett_inventory._build_partition_def",
        return_value=partition_def,
    ) as mock_build_partition, mock.patch(
        "sharkninja.third_party_logistics.assets.barrett_inventory.sn_snowflake.Client"
    ) as mock_client:
        client_instance = mock_client.return_value
        barrett_inventory.barrett_inventory_snowflake_table(
            context, s3_resource, snowflake_resource
        )

    snowflake_resource.get_connection.assert_called_once_with()
    mock_build_partition.assert_called_once_with(context)
    mock_client.assert_called_once_with(
        context.log,
        s3_resource,
        barrett_inventory.DATA_SET_DEF,
        connection,
    )
    client_instance.copy_file_into_table.assert_called_once_with(
        f"2350_InventorySync_{timestamp}.csv",
        partition_def,
    )


def test_build_partition_def() -> None:
    """Tests `_build_partition_def`."""
    context = dagster.build_asset_context(partition_key="20250917000758389")

    partition_def = barrett_inventory._build_partition_def(context)

    expected_path_tail = f"{context.partition_key}{division.COMPRESSED_CSV}"
    expected_path = barrett_inventory.DATA_SET_DEF.path / expected_path_tail
    assert partition_def.data_set_def == barrett_inventory.DATA_SET_DEF
    assert partition_def.timestamp == context.partition_key
    assert partition_def.path == expected_path
    assert partition_def.path_relative_to_data_set == expected_path_tail
