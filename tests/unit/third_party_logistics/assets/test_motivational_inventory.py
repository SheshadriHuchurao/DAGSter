"""In this module are tests for the module `motivational_inventory`."""

import datetime
import pathlib
from unittest import mock

import dagster
from sharkninja.third_party_logistics.assets import motivational_inventory

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_motivational_inventory_local() -> None:
    """Tests the asset `motivational_inventory_local`."""
    context = _build_context()
    sftp_resource = mock.Mock()
    expected_file_name = "142-ClientInventory-20250810.txt"
    expected_path = motivational_inventory._DOWNLOAD_DIR / expected_file_name
    archive_sftp_path = (
        motivational_inventory.INITIAL_SFTP_DIRECTORY / expected_file_name
    )
    with mock.patch(
        "sharkninja.third_party_logistics.assets.motivational_inventory.utils"
        ".download_file_from_sftp"
    ) as mock_download:
        mock_download.return_value = expected_path
        result = motivational_inventory.motivational_inventory_local(
            context, sftp_resource, archive_sftp_path
        )
    mock_download.assert_called_once_with(
        context,
        archive_sftp_path,
        sftp_resource,
        motivational_inventory._DOWNLOAD_DIR,
    )
    assert result == expected_path


def test_motivational_inventory_archived() -> None:
    """Tests the asset `motivational_inventory_archived`."""
    context = _build_context()
    sftp_resource = mock.Mock()
    expected_file_name = "142-ClientInventory-20250810.txt"
    expected_path = (
        motivational_inventory._ARCHIVE_SFTP_DIRECTORY / expected_file_name
    )
    with mock.patch(
        "sharkninja.third_party_logistics.assets.motivational_inventory.sftp.archive"
    ) as mock_archive:
        mock_archive.return_value = expected_path
        result = motivational_inventory.motivational_inventory_archived(
            context, sftp_resource
        )
    mock_archive.assert_called_once_with(
        context.log,
        sftp_resource,
        expected_file_name,
        motivational_inventory.INITIAL_SFTP_DIRECTORY,
        motivational_inventory._ARCHIVE_SFTP_DIRECTORY,
    )
    assert result == expected_path


def test_motivational_inventory_gzipped() -> None:
    """Tests the asset `motivational_inventory_gzipped`."""
    source_path = pathlib.Path("142-ClientInventory-20250810.txt")
    csv_path = source_path.with_suffix(".csv")
    gz_path = csv_path.with_suffix(".csv.gz")
    with mock.patch.object(pathlib.Path, "rename") as mock_rename:
        with mock.patch(
            "sharkninja.third_party_logistics.assets.motivational_inventory.utils.gzip_file",
            return_value=gz_path,
        ) as mock_gzip:
            result = motivational_inventory.motivational_inventory_gzipped(
                source_path
            )
    mock_rename.assert_called_once_with(csv_path)
    mock_gzip.assert_called_once_with(csv_path)
    assert result == gz_path


def test_motivational_inventory_in_s3_bucket() -> None:
    """Tests the asset `motivational_inventory_in_s3_bucket`."""
    context = _build_context()
    s3_resource = mock.Mock()
    file_path = pathlib.Path(
        "tmp_motivational/142-ClientInventory-20250810.csv.gz"
    )
    expected_partition_def = motivational_inventory._build_partition_def(
        context
    )
    with mock.patch(
        "sharkninja.third_party_logistics.assets.motivational_inventory.utils.upload_file_to_s3"
    ) as mock_upload:
        motivational_inventory.motivational_inventory_in_s3_bucket(
            context, s3_resource, file_path
        )
    mock_upload.assert_called_once()
    assert mock_upload.call_args[0][0] == s3_resource
    assert mock_upload.call_args[0][1] == expected_partition_def
    assert mock_upload.call_args[0][2] == file_path


def test_motivational_inventory_snowflake_table() -> None:
    """Tests the asset `motivational_inventory_snowflake_table`."""
    context = _build_context()
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )
    expected_partition_def = motivational_inventory._build_partition_def(
        context
    )
    with mock.patch(
        "sharkninja.third_party_logistics.assets.motivational_inventory.sn_snowflake.Client"
    ) as mock_client:
        client_instance = mock_client.return_value
        motivational_inventory.motivational_inventory_snowflake_table(
            context, s3_resource, snowflake_resource
        )
    mock_client.assert_called_once_with(
        context.log,
        s3_resource,
        motivational_inventory.DATA_SET_DEF,
        connection,
    )
    snowflake_resource.get_connection.assert_called_once_with()
    assert client_instance.copy_file_into_table.call_args[0][0] == (
        "142-ClientInventory-20250810.txt"
    )
    assert (
        client_instance.copy_file_into_table.call_args[0][1]
        == expected_partition_def
    )


def test_form_file_name() -> None:
    """Tests the helper function `_form_file_name`."""
    context = _build_context()
    result = motivational_inventory._form_file_name(context)
    assert result == "142-ClientInventory-20250810.txt"


def test_build_partition_def() -> None:
    """Tests the helper function `_build_partition_def`."""
    context = _build_context()
    result = motivational_inventory._build_partition_def(context)
    assert result.date == datetime.date(2025, 8, 10)
    assert result.merchant_id == 142
    assert result.path_relative_to_data_set == pathlib.Path(
        "2025/08/10/142.csv.gz"
    )


def _build_context() -> dagster.AssetExecutionContext:
    """Builds an asset execution context for tests."""
    return dagster.build_asset_context(
        partition_key=dagster.MultiPartitionKey(
            {
                motivational_inventory.DATE: "2025-08-10",
                motivational_inventory.MERCHANT_ID: "142",
            }
        )
    )
