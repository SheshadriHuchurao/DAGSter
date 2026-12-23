"""Create resource for GFK to setup different job/asset for each table."""

from __future__ import annotations

import gzip
import io
from typing import Optional

import pandas as pd

from dagster import resource
from sharkninja.gfk import _constants as _gfk_constant


@resource(
    config_schema={
        "monthly_report_id": str,
        "monthly_report_name": str,
        "data_key": str,
    }
)
def gfk_report_resource(init_context) -> dict:
    """Return the configured GFK report metadata."""
    config = init_context.resource_config

    return {
        "report_id": config["monthly_report_id"],
        "report_name": config["monthly_report_name"],
        "data_key": config["data_key"],
    }


def compress_dataframe(df: pd.DataFrame) -> io.BytesIO:
    """Convert dataframe to gzipped CSV in memory."""
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    csv_bytes = csv_buffer.getvalue().encode("utf-8")

    gzip_buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=gzip_buffer, mode="wb") as gz:
        gz.write(csv_bytes)
    gzip_buffer.seek(0)
    return gzip_buffer


def get_table_name_by_report_id(report_id: int) -> Optional[str]:
    """Return the target Snowflake table name based on the report_id."""
    for item in _gfk_constant.MONTHLY_REPORT_LIST:
        if item["report_id"] == int(report_id):
            # ITEM and BRAND cannot both match, so no need for elif
            if item["data_key"] == "ITEM":
                return "items_monthly_revised"
            if item["data_key"] == "BRAND":
                return "brands_monthly_revised"

    return None
