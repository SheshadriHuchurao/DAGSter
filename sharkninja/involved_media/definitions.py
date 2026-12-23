"""In this module is an object containing Involved Media Dagster definitions."""

from typing import Sequence, cast

import dagster
from dagster import (
    DefaultScheduleStatus,
    EnvVar,
    ScheduleDefinition,
    load_assets_from_package_module,
)
from sharkninja.common import asset_config, sftp

from . import _constants
from . import assets as project_assets

all_assets = load_assets_from_package_module(
    project_assets, group_name=_constants.GROUP_NAME
)
assets = cast(Sequence[dagster.AssetsDefinition], all_assets)
file_feed_config = asset_config.FileFeedConfig(
    file_path="SN_INV_Daily_Spend.csv"
)

# pylint: disable=assignment-from-no-return
involved_media_job = dagster.define_asset_job(
    name="involved_media",
    selection=dagster.AssetSelection.assets(*assets),
    config=dagster.RunConfig(
        {
            "involved_media_local": file_feed_config,
            "involved_media_snowflake_table": file_feed_config,
        }
    ),
)
# pylint: enable=assignment-from-no-return

defs = dagster.Definitions(
    assets=all_assets,
    resources={
        "involved_media_sftp": sftp.Resource(
            host=EnvVar("INVOLVED_MEDIA_SFTP_HOST"),
            username=EnvVar("INVOLVED_MEDIA_SFTP_USER"),
            password=EnvVar("INVOLVED_MEDIA_SFTP_PASSWORD"),
        )
    },
    jobs=[involved_media_job],
    schedules=[
        ScheduleDefinition(
            name="involved_media_daily_schedule",
            job=involved_media_job,
            cron_schedule="0 12,18 * * *",
            execution_timezone="America/New_York",
            default_status=DefaultScheduleStatus.RUNNING,
        )
    ],
)
