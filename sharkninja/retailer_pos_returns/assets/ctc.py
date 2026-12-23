"""CTC configuration and asset."""

from typing import Final

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import sftp
from sharkninja.retailer_pos_returns.assets import _common

config = _common.SingleDataSetConfig("CTC")
_DOWNLOAD_DIR: Final = _common.DOWNLOAD_DIR / config.data_set_name


@dagster.asset(partitions_def=config.partitions_def)
def ctc_snowflake(
    context: dagster.AssetExecutionContext,
    retailer_pos_returns_sftp: sftp.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """CTC POS returns data in a Snowflake table."""
    file_path = _common.download_file(
        context,
        retailer_pos_returns_sftp,
        config.sftp_dir,
        _DOWNLOAD_DIR,
    )
    raw = pd.read_excel(
        file_path, sheet_name="Report_2", header=2, dtype=object
    )
    # Excel uses one-based row numbers, and row 3 contains the header.
    raw.index = raw.index + 4
    renamed = raw.rename(columns=_change_name)
    _common.copy_data_frame_to_snowflake(
        context,
        s3_resource,
        snowflake,
        config.data_set_name,
        renamed,
    )


def _change_name(original_name: str) -> str:
    no_hash = original_name.replace("#", "number")
    no_no = no_hash.replace("No.", "number")
    no_na = no_no.replace("N/A", "not_applicable")
    no_open_paren = no_na.replace("(", "")
    no_close_paren = no_open_paren.replace(")", "")
    stripped = no_close_paren.strip()
    no_spaces = stripped.replace(" ", "_")
    return no_spaces.lower()
