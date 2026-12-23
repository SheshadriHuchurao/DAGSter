"""Walmart US constants and asset."""

from typing import Final

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import sftp
from sharkninja.retailer_pos_returns.assets import _common

config = _common.SingleDataSetConfig("Walmart US")
_DOWNLOAD_DIR: Final = _common.DOWNLOAD_DIR / config.data_set_name


@dagster.asset(partitions_def=config.partitions_def)
def walmart_us_snowflake(
    context: dagster.AssetExecutionContext,
    retailer_pos_returns_sftp: sftp.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Walmart US POS returns data in a Snowflake table."""
    file_path = _common.download_file(
        context,
        retailer_pos_returns_sftp,
        config.sftp_dir,
        _DOWNLOAD_DIR,
    )
    df = pd.read_excel(file_path, sheet_name="Sheet1")
    # Make the Pandas data frame index match the Excel file row number.
    df.index = df.index + 2
    _common.copy_data_frame_to_snowflake(
        context,
        s3_resource,
        snowflake,
        config.data_set_name,
        df,
    )
