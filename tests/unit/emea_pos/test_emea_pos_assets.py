"""Unit tests for `sharkninja.emea_pos._assets`."""

import pathlib
from unittest import mock

import dagster
from sharkninja.common import env_id
from sharkninja.emea_pos import _assets, _constants


def test_emea_pos_local_downloads_partition_file() -> None:
    """Local EMEA POS asset output path from the SFTP download helper."""
    context = dagster.build_asset_context(partition_key="41114_jlp.csv")
    sftp_resource = mock.Mock()
    expected_path = pathlib.Path("./tmp_emea_pos/41114_jlp.csv")

    with mock.patch.object(
        _assets.utils,
        "download_file_from_sftp",
        return_value=expected_path,
    ) as download_file:
        result = _assets.emea_pos_local(context, sftp_resource)

    assert result == expected_path
    download_file.assert_called_once_with(
        context,
        pathlib.Path("41114_jlp.csv"),
        sftp_resource,
        pathlib.Path("./tmp_emea_pos"),
    )


def test_emea_pos_in_s3_bucket_uploads_file_to_expected_location() -> None:
    """EMEA POS source file uploaded to the expected S3 bucket key."""
    context = dagster.build_asset_context(partition_key="41114_jlp.csv")
    s3_client = mock.Mock()
    s3_resource = mock.Mock()
    s3_resource.get_client.return_value = s3_client
    file_path = pathlib.Path("/tmp/41114_jlp.csv")

    with mock.patch.dict("os.environ", {"EMEA_POS_S3_BUCKET": "test-bucket"}):
        _assets.emea_pos_in_s3_bucket(context, s3_resource, file_path)

    s3_resource.get_client.assert_called_once_with()
    s3_client.upload_file.assert_called_once_with(
        "/tmp/41114_jlp.csv",
        "test-bucket",
        "raw/jlp_uk/edi/41114_jlp.csv",
    )


def test_emea_pos_in_s3_bucket_uploads_expert_za_file() -> None:
    """Expert SA source file uploaded to the Expert SA S3 folder."""
    context = dagster.build_asset_context(partition_key="41261_expert.edi")
    s3_client = mock.Mock()
    s3_resource = mock.Mock()
    s3_resource.get_client.return_value = s3_client
    file_path = pathlib.Path("/tmp/41261_expert.edi")

    with mock.patch.dict("os.environ", {"EMEA_POS_S3_BUCKET": "test-bucket"}):
        _assets.emea_pos_in_s3_bucket(context, s3_resource, file_path)

    s3_resource.get_client.assert_called_once_with()
    s3_client.upload_file.assert_called_once_with(
        "/tmp/41261_expert.edi",
        "test-bucket",
        "raw/expert_za/edi/41261_expert.edi",
    )


def test_emea_pos_in_s3_bucket_cleans_file_name() -> None:
    """EMEA POS source file uploaded with cleaned file name."""
    context = dagster.build_asset_context(
        partition_key="45221_SLSRPT_$[SOURCE_FILENAME]_0009786658.edi"
    )
    s3_client = mock.Mock()
    s3_resource = mock.Mock()
    s3_resource.get_client.return_value = s3_client
    file_path = pathlib.Path(
        "/tmp/45221_SLSRPT_$[SOURCE_FILENAME]_0009786658.edi"
    )

    with mock.patch.dict("os.environ", {"EMEA_POS_S3_BUCKET": "test-bucket"}):
        _assets.emea_pos_in_s3_bucket(context, s3_resource, file_path)

    s3_resource.get_client.assert_called_once_with()
    s3_client.upload_file.assert_called_once_with(
        "/tmp/45221_SLSRPT_$[SOURCE_FILENAME]_0009786658.edi",
        "test-bucket",
        "raw/euronicsdaily_de/edi/45221_SLSRPT_0009786658.edi",
    )


def test_emea_pos_archived_moves_the_file_in_prod() -> None:
    """An EMEA POS file moved to the archive by the production deployment."""
    file_name = "41114_jlp.edi"
    context = dagster.build_asset_context(partition_key=file_name)
    sftp_resource = mock.Mock()

    with mock.patch.object(
        _assets.env_id, "environment", env_id.Environment.PROD
    ), mock.patch.object(_assets.sftp, "archive") as archive:
        _assets.emea_pos_archived(context, sftp_resource)

    archive.assert_called_once_with(
        context.log,
        sftp_resource,
        file_name,
        _constants.SFTP_DIRECTORY,
        _constants.ARCHIVE_SFTP_DIRECTORY,
    )


def test_emea_pos_archived_moves_no_file_outside_prod() -> None:
    """No SFTP file moved by a deployment other than production.

    Every deployment reads the same SFTP server, so a branch deployment that
    archived would take a file out of the directory production polls before
    production had ingested it.
    """
    context = dagster.build_asset_context(partition_key="41114_jlp.edi")
    sftp_resource = mock.Mock()

    with mock.patch.object(
        _assets.env_id, "environment", env_id.Environment.STG
    ), mock.patch.object(_assets.sftp, "archive") as archive:
        _assets.emea_pos_archived(context, sftp_resource)

    archive.assert_not_called()
    sftp_resource.get_client.assert_not_called()
