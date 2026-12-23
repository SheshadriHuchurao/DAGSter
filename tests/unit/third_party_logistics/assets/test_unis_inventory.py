"""In this module are tests for the module `unis_inventory`."""

import pathlib
from typing import Final
from unittest import mock

import pytest

import dagster
from sharkninja.common import division
from sharkninja.third_party_logistics.assets import unis_inventory

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_unis_inventory_local() -> None:
    """Tests the asset `unis_inventory_local`."""
    context = dagster.build_asset_context(partition_key="2025-07-04")
    sftp_resource = mock.Mock()
    file_name = "shark_ninja_daily_inventory_report_2025-07-04_.xlsx"
    archive_sftp_path = unis_inventory._ARCHIVE_SFTP_DIRECTORY / file_name
    expected_path = unis_inventory._DOWNLOAD_DIR / file_name
    with mock.patch(
        "sharkninja.third_party_logistics.assets.unis_inventory.utils.download_file_from_sftp"
    ) as mock_download:
        mock_download.return_value = expected_path
        result = unis_inventory.unis_inventory_local(
            context, sftp_resource, archive_sftp_path
        )
    mock_download.assert_called_once_with(
        context, archive_sftp_path, sftp_resource, unis_inventory._DOWNLOAD_DIR
    )
    assert result == expected_path


def test_unis_inventory_archived() -> None:
    """Tests the asset `unis_inventory_archived`."""
    context = dagster.build_asset_context(partition_key="2025-07-04")
    sftp_resource = mock.Mock()
    expected_path = (
        unis_inventory._ARCHIVE_SFTP_DIRECTORY
        / "shark_ninja_daily_inventory_report_2025-07-04_.xlsx"
    )
    with mock.patch(
        "sharkninja.third_party_logistics.assets.unis_inventory.sftp.archive"
    ) as mock_archive:
        mock_archive.return_value = expected_path
        result = unis_inventory.unis_inventory_archived(context, sftp_resource)
    mock_archive.assert_called_once_with(
        context.log,
        sftp_resource,
        "shark_ninja_daily_inventory_report_2025-07-04_.xlsx",
        unis_inventory.INITIAL_SFTP_DIRECTORY,
        unis_inventory._ARCHIVE_SFTP_DIRECTORY,
    )
    assert result == expected_path


def test_unis_inventory_archived_raises_on_os_error() -> None:
    """Tests that an `OSError` from `sftp.archive` is logged and re-raised."""
    context = dagster.build_asset_context(partition_key="2025-12-31")
    sftp_resource = mock.Mock()
    message: Final = "Unable to rename file or folder"
    with mock.patch(
        "sharkninja.third_party_logistics.assets.unis_inventory.sftp.archive"
    ) as mock_archive:
        mock_archive.side_effect = OSError(message)
        with pytest.raises(OSError, match=message):
            unis_inventory.unis_inventory_archived(context, sftp_resource)


def test_unis_inventory_gzipped() -> None:
    """Tests the asset `unis_inventory_gzipped`."""
    context = dagster.build_asset_context()
    source_path = pathlib.Path("inventory.xlsx")
    df_mock = mock.MagicMock()
    with mock.patch(
        "sharkninja.third_party_logistics.assets.unis_inventory.pd.read_excel",
        return_value=df_mock,
    ) as mock_read_excel:
        result = unis_inventory.unis_inventory_gzipped(context, source_path)
    mock_read_excel.assert_called_once_with(source_path, sheet_name="data")
    expected_csv_path = source_path.with_suffix(division.COMPRESSED_CSV)
    df_mock.to_csv.assert_called_once_with(
        expected_csv_path, index=False, compression="gzip"
    )
    assert result == expected_csv_path


def test_unis_inventory_in_s3_bucket() -> None:
    """Tests the asset `unis_inventory_in_s3_bucket`."""
    context = dagster.build_asset_context(partition_key="2025-07-04")
    s3_resource = mock.Mock()
    file_path = pathlib.Path(
        "tmp_unis/shark_ninja_daily_inventory_report_2025-07-04_.csv.gz"
    )
    with mock.patch(
        "sharkninja.third_party_logistics.assets.unis_inventory.utils.upload_file_to_s3"
    ) as mock_upload:
        unis_inventory.unis_inventory_in_s3_bucket(
            context, s3_resource, file_path
        )
    assert mock_upload.call_args[0][0] == s3_resource
    assert str(mock_upload.call_args[0][1].path).endswith(
        "third-party-logistics/unis-inventory-2/2025/07/04.csv.gz"
    )
    assert mock_upload.call_args[0][2] == file_path


def test_unis_inventory_snowflake_table() -> None:
    """Tests the asset `unis_inventory_snowflake_table`."""
    context = dagster.build_asset_context(partition_key="2025-07-04")
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )
    with mock.patch(
        "sharkninja.third_party_logistics.assets.unis_inventory.sn_snowflake.Client"
    ) as mock_client:
        client_instance = mock_client.return_value
        unis_inventory.unis_inventory_snowflake_table(
            context, s3_resource, snowflake_resource
        )
    snowflake_resource.get_connection.assert_called_once_with()
    mock_client.assert_called_once_with(
        context.log,
        s3_resource,
        unis_inventory.DATA_SET_DEF,
        connection,
    )
    assert (
        client_instance.copy_file_into_table.call_args[0][0]
        == "shark_ninja_daily_inventory_report_2025-07-04_.xlsx"
    )
    assert str(
        client_instance.copy_file_into_table.call_args[0][1].path
    ).endswith("third-party-logistics/unis-inventory-2/2025/07/04.csv.gz")
