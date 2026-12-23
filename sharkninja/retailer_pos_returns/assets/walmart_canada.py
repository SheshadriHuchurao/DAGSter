"""Walmart Canada constants and asset."""

from typing import Final

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import sftp
from sharkninja.retailer_pos_returns.assets import _common

config = _common.SingleDataSetConfig("Walmart Canada")
_DOWNLOAD_DIR: Final = _common.DOWNLOAD_DIR / config.data_set_name
_ROWS_TO_SCAN: Final = 100
_HEADER_NAMES: Final = {"WM Week", "Vendor Stk Nbr"}


@dagster.asset(partitions_def=config.partitions_def)
def walmart_canada_snowflake(
    context: dagster.AssetExecutionContext,
    retailer_pos_returns_sftp: sftp.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Walmart Canada POS returns data in a Snowflake table."""
    file_path = _common.download_file(
        context,
        retailer_pos_returns_sftp,
        config.sftp_dir,
        _DOWNLOAD_DIR,
    )
    probe = pd.read_excel(file_path, header=None, nrows=_ROWS_TO_SCAN)
    mask = probe.apply(
        lambda r: _HEADER_NAMES.issubset(set(r.astype(str).str.strip())),
        axis=1,
    )
    header_idx = mask.idxmax()
    if not (mask.any() and isinstance(header_idx, int)):
        raise ValueError(
            f"Header row not found in the first {_ROWS_TO_SCAN} rows."
        )
    raw = pd.read_excel(file_path, header=header_idx)
    renamed = raw.rename(columns=_change_name)
    # Make the Pandas data frame index match the Excel file row number,
    # so we can trace each row back to the original Excel file.
    renamed.index = renamed.index + header_idx + 2
    _common.copy_data_frame_to_snowflake(
        context,
        s3_resource,
        snowflake,
        config.data_set_name,
        renamed,
    )


def _change_name(original_name: str) -> str:
    stripped = original_name.strip()
    no_spaces = stripped.replace(" ", "_")
    return no_spaces.lower()
