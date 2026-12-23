"""Sam's Club constants and asset."""

from typing import Final

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import sftp
from sharkninja.retailer_pos_returns.assets import _common

config = _common.SingleDataSetConfig("Sam's Club")
_DOWNLOAD_DIR: Final = _common.DOWNLOAD_DIR / config.data_set_name


@dagster.asset(partitions_def=config.partitions_def)
def sams_club_snowflake(
    context: dagster.AssetExecutionContext,
    retailer_pos_returns_sftp: sftp.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Sam's Club POS returns data in a Snowflake table."""
    file_path = _common.download_file(
        context,
        retailer_pos_returns_sftp,
        config.sftp_dir,
        _DOWNLOAD_DIR,
    )
    raw = pd.read_excel(file_path, sheet_name="1", header=10, dtype=object)
    renamed = raw.rename(columns=_change_name)
    # The first data row is Excel row 12 because the header is on row 11.
    renamed.index = renamed.index + 12
    _common.copy_data_frame_to_snowflake(
        context,
        s3_resource,
        snowflake,
        config.data_set_name,
        renamed,
    )


def _change_name(original_name: str) -> str:
    no_bracketed_phrase = original_name.replace(" [ Item Own Items ]", "")
    no_parenthetical = no_bracketed_phrase.replace(" (helper)", "")
    no_ampersand = no_parenthetical.replace("B&M", "brick_and_mortar")
    no_plus_sign = no_ampersand.replace("+", "plus")
    no_percent_sign = no_plus_sign.replace("%", "percent")
    stripped = no_percent_sign.strip()
    no_spaces = stripped.replace(" ", "_")
    return no_spaces.lower()
