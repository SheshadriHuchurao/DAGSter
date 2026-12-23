"""Home Depot configuration and asset."""

from typing import Final

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import sftp
from sharkninja.retailer_pos_returns.assets import _common

config = _common.SingleDataSetConfig("Home Depot")
_DOWNLOAD_DIR: Final = _common.DOWNLOAD_DIR / config.data_set_name


@dagster.asset(partitions_def=config.partitions_def)
def home_depot_snowflake(
    context: dagster.AssetExecutionContext,
    retailer_pos_returns_sftp: sftp.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Home Depot POS returns data in a Snowflake table."""
    file_path = _common.download_file(
        context,
        retailer_pos_returns_sftp,
        config.sftp_dir,
        _DOWNLOAD_DIR,
    )
    raw = pd.read_excel(file_path, sheet_name="Sheet1")
    # Excel uses one-based row numbers, and row 1 contains the header.
    raw.index = raw.index + 2
    renamed = raw.rename(columns=_change_name)
    no_grand_total = renamed[renamed["row_labels"] != "Grand Total"]
    no_blank_units = no_grand_total[no_grand_total["rtv_units"].notna()]
    _common.copy_data_frame_to_snowflake(
        context,
        s3_resource,
        snowflake,
        config.data_set_name,
        no_blank_units,
    )


def _change_name(original_name: str) -> str:
    no_dollar_sign = original_name.replace(" $", "")
    no_percent_sign = no_dollar_sign.replace(" %", "")
    no_spaces = no_percent_sign.replace(" ", "_")
    return no_spaces.lower()
