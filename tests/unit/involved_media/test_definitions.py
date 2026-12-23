"""Tests for the Involved Media project."""

import pathlib
from typing import Sequence, cast
from unittest import mock

import dagster

# In tests we assume these are asset definitions.
from dagster import AssetsDefinition
from sharkninja.common import asset_config, constants
from sharkninja.involved_media import _constants, definitions
from sharkninja.involved_media.assets import main

# pylint: disable=protected-access


def test_involved_media_local() -> None:
    """Tests that the local asset downloads using the helper utility."""
    context = dagster.build_asset_context()
    sftp_resource = mock.Mock()
    config = asset_config.FileFeedConfig(file_path="remote/file.txt")
    with mock.patch(
        "sharkninja.involved_media.assets.main.utils.download_file_from_sftp"
    ) as mock_download:
        expected_path = pathlib.Path("local.txt")
        mock_download.return_value = expected_path
        result = main.involved_media_local(context, config, sftp_resource)
    mock_download.assert_called_once_with(
        context,
        pathlib.Path("remote/file.txt"),
        sftp_resource,
        main._DOWNLOAD_DIR,
    )
    assert result == expected_path


def test_involved_media_in_s3_bucket() -> None:
    """Tests that the S3 asset deletes the old object and uploads the file."""
    context = dagster.build_asset_context()
    s3_resource = mock.Mock()
    s3_client = s3_resource.get_client.return_value
    local_path = pathlib.Path("local.txt")
    with mock.patch(
        "sharkninja.involved_media.assets.main.utils.upload_file_to_s3"
    ) as mock_upload:
        main.involved_media_in_s3_bucket(context, s3_resource, local_path)
    s3_resource.get_client.assert_called_once_with()
    s3_client.delete_object.assert_called_once_with(
        Bucket=constants.BUCKET, Key=str(_constants.DATA_SET_DEF.path)
    )
    mock_upload.assert_called_once_with(
        s3_resource, _constants.DATA_SET_DEF, local_path
    )


def test_involved_media_snowflake_table() -> None:
    """Tests that the Snowflake asset truncates and loads."""
    context = dagster.build_asset_context()
    s3_resource = mock.Mock()
    snowflake = mock.MagicMock()
    local_path = pathlib.Path("local.txt")
    with mock.patch(
        "sharkninja.involved_media.assets.main.sn_snowflake.Client"
    ) as mock_client:
        main.involved_media_snowflake_table(
            context, s3_resource, snowflake, local_path
        )
    snowflake.get_connection.assert_called_once_with()
    mock_client.assert_called_once()
    instance = mock_client.return_value
    instance.create_table_declare_schema.assert_called_once_with()
    instance.truncate_table.assert_called_once_with()
    instance.copy_file_into_table.assert_called_once_with(local_path.name)


def test_involved_media_schedule() -> None:
    """Tests that the schedule is defined with the expected cron."""
    schedule = cast(
        dagster.ScheduleDefinition,
        next(
            s
            for s in (definitions.defs.schedules or [])
            if s.name == "involved_media_daily_schedule"
        ),
    )
    assert schedule.cron_schedule == "0 12,18 * * *"
    assert schedule.execution_timezone == "America/New_York"
    assert schedule.default_status == dagster.DefaultScheduleStatus.RUNNING


def test_involved_media_assets_loaded() -> None:
    """Tests that all assets are loaded in the definitions object."""
    assets = cast(Sequence[AssetsDefinition], definitions.all_assets)
    asset_names = {asset.key.path[-1] for asset in assets}
    assert {
        "involved_media_local",
        "involved_media_in_s3_bucket",
        "involved_media_snowflake_table",
    } == asset_names
