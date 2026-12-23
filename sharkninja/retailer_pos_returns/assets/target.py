"""Target configuration and asset."""

import types
from typing import Final

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import sftp
from sharkninja.retailer_pos_returns.assets import _common

config = _common.SingleDataSetConfig("Target Data")
_DOWNLOAD_DIR: Final = _common.DOWNLOAD_DIR / config.data_set_name


_BARCODE: Final = "BARCODE (UPC)"
_DCPI: Final = "DPCI"
_NAME_MAPPING: Final = types.MappingProxyType(
    {
        "DATE": "date",
        "MFG STYLE": "manufacturing_style",
        _BARCODE: "barcode_upc",
        _DCPI: "dpci",
        "ITEM DESCRIPTION": "item_description",
        "RETURN U - GUEST RETURNS": "return_units_guest_returns",
        "RETURN $ - GUEST RETURNS": "return_dollars_guest_returns",
        "SALES U": "sales_units",
        "SALES $": "sales_dollars",
    }
)


@dagster.asset(partitions_def=config.partitions_def)
def target_snowflake(
    context: dagster.AssetExecutionContext,
    retailer_pos_returns_sftp: sftp.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Target POS returns data in a Snowflake table."""
    file_path = _common.download_file(
        context,
        retailer_pos_returns_sftp,
        config.sftp_dir,
        _DOWNLOAD_DIR,
    )
    raw = pd.read_csv(file_path, dtype={_BARCODE: str, _DCPI: str})
    # Excel uses one-based row numbers, and row 1 contains the header.
    raw.index = raw.index + 2
    renamed = raw.rename(columns=_change_name)
    renamed.dropna(
        how="all",
        subset=[
            "return_units_guest_returns",
            "return_dollars_guest_returns",
        ],
        inplace=True,
    )
    for possible_format in ("%m-%d-%Y", "%m/%d/%Y"):
        try:
            renamed["date"] = pd.to_datetime(
                renamed["date"], format=possible_format
            )
            break
        except ValueError:
            pass
    for name in (
        "return_units_guest_returns",
        "return_dollars_guest_returns",
        "sales_units",
        "sales_dollars",
    ):
        try:
            renamed[name] = renamed[name].str.replace("$", "", regex=False)
            renamed[name] = renamed[name].str.replace(",", "", regex=False)
            renamed[name] = renamed[name].str.replace(
                r"^\((.*)\)$", r"-\1", regex=True
            )
        except AttributeError:
            pass
    _common.copy_data_frame_to_snowflake(
        context,
        s3_resource,
        snowflake,
        config.data_set_name,
        renamed,
    )


def _change_name(original_name: str) -> str:
    return _NAME_MAPPING.get(original_name, original_name)
