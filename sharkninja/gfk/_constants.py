"""In this module are constants shared within this package."""

import types
from datetime import datetime
from typing import Final

import dagster
from dagster import EnvVar
from sharkninja.common import division

_dagster_aws_bucket = EnvVar("DAGSTER_AWS_BUCKET").get_value()
if not _dagster_aws_bucket:
    raise RuntimeError(
        "DAGSTER_AWS_BUCKET environment variable must be set and non-empty"
    )
DAGSTER_AWS_BUCKET: Final = _dagster_aws_bucket

GFK: Final = division.DomainName("gfk")
DATA_SET_DEF: Final = division.PartitionedDataSetDef(GFK, "gfk_monthly")

# GfK changes the header case, spaces and end dots between files. The
# transform normalizes the headers and these keys before it matches them.
MONTHLY_BRAND_RENAME_MAP = {
    "ATTRIBUTE 1": "attribute_1",
    "ATTRIBUTE 2": "attribute_2",
    "ATTRIBUTE 3": "attribute_3",
    "ATTRIBUTE 4": "attribute_4",
    "ATTRIBUTE 5": "attribute_5",
    "BRAND": "brand",
    "Channel/Price Segment": "channel_price_segment",
    "Country": "country",
    "Period": "period",
    "ReportingProductgroup": "reporting_product_group",
    "SALES VALUE <LC>": "sales_value_lc",
    "SALES UNITS.": "sales_units",
    "SDA TOTAL TYPES": "sda_total_types",
    "SELLING SHOPS": "selling_shops",
    "UNW. DIST": "unw_dist",
    "WGT. DIST": "wgt_dist",
}

# Keep canonical load columns separate from rename-map values.
# They look similar, but serve a different purpose:
# - rename maps translate source headers -> internal names
# - canonical columns define required final schema + exact load order
# The explicit order is important because Snowflake COPY is positional.
MONTHLY_CANONICAL_COLUMNS: Final = {
    "ITEM": [
        "reporting_product_group",
        "period",
        "brand",
        "item",
        "sda_total_types",
        "attribute_1",
        "attribute_2",
        "attribute_3",
        "attribute_4",
        "attribute_5",
        "country",
        "sales_value_lc",
        "sales_units",
        "unw_dist",
        "wgt_dist",
        "selling_shops",
    ],
    "BRAND": [
        "reporting_product_group",
        "sda_total_types",
        "attribute_1",
        "attribute_2",
        "attribute_3",
        "attribute_4",
        "attribute_5",
        "channel_price_segment",
        "brand",
        "period",
        "country",
        "sales_value_lc",
        "sales_units",
        "unw_dist",
        "wgt_dist",
        "selling_shops",
    ],
}

MONTHLY_GROUP_NAME: Final = "gfk_monthly"

MONTHLY_ITEM_RENAME_MAP = {
    "ATTRIBUTE 1": "attribute_1",
    "ATTRIBUTE 2": "attribute_2",
    "ATTRIBUTE 3": "attribute_3",
    "ATTRIBUTE 4": "attribute_4",
    "ATTRIBUTE 5": "attribute_5",
    "BRAND": "brand",
    "Country": "country",
    "Item": "item",
    "Period": "period",
    "ReportingProductgroup": "reporting_product_group",
    "SALES VALUE <LC>": "sales_value_lc",
    "SALES UNITS.": "sales_units",
    "SDA TOTAL TYPES": "sda_total_types",
    "SELLING SHOPS": "selling_shops",
    "UNW. DIST": "unw_dist",
    "WGT. DIST": "wgt_dist",
}

MONTHLY_RENAME_MAPS = {
    "BRAND": MONTHLY_BRAND_RENAME_MAP,
    "ITEM": MONTHLY_ITEM_RENAME_MAP,
}

# ordered by country, and within each country/group: BRAND before ITEM
MONTHLY_REPORT_LIST: Final = [
    {
        "data_key": "BRAND",
        "report_name": "DE Mth Brand SKA +FC",
        "report_id": 5585610,
    },
    {
        "data_key": "BRAND",
        "report_name": "DE Mth SteamCleaner Brand SKA +FC",
        "report_id": 5608910,
    },
    {
        "data_key": "ITEM",
        "report_name": "DE Mth SKU SKA +FC",
        "report_id": 5585580,
    },
    {
        "data_key": "ITEM",
        "report_name": "DE Mth SteamCleaner SKU SKA +FC",
        "report_id": 5608920,
    },
    {
        "data_key": "BRAND",
        "report_name": "FR Mth Brand SKA +FC",
        "report_id": 5593380,
    },
    {
        "data_key": "ITEM",
        "report_name": "FR Mth SKU SKA +FC",
        "report_id": 5593400,
    },
    {
        "data_key": "BRAND",
        "report_name": "GB Mth Brand SKA +FC",
        "report_id": 5590690,
    },
    {
        "data_key": "ITEM",
        "report_name": "GB Mth SKU SKA +FC",
        "report_id": 5590700,
    },
    {
        "data_key": "BRAND",
        "report_name": "Scandinavia Mth Brand SKA +FC",
        "report_id": 5599450,
    },
    {
        "data_key": "ITEM",
        "report_name": "Scandinavia Mth SKU SKA +FC",
        "report_id": 5599440,
    },
]

# A NULL in these columns makes the row unusable downstream, because
# dbt keeps the latest load per product group, country and period.
MONTHLY_REQUIRED_VALUE_COLUMNS: Final = {
    "ITEM": ["reporting_product_group", "period", "brand", "item"],
    "BRAND": ["reporting_product_group", "period", "brand"],
}

# The first of these columns marks the end of the descriptive columns in
# every monthly layout. Blank-header repair does not move values past it.
MONTHLY_NUMERIC_COLUMNS: Final = [
    "sales_value_lc",
    "sales_units",
    "unw_dist",
    "wgt_dist",
    "selling_shops",
]

# Monthly periods look like "SEP 26". dbt also accepts "SEP-26".
MONTHLY_PERIOD_PATTERN: Final = (
    r"^(JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)[ -]\d{2}$"
)

# Weekly CSV files have the monthly headers, but the weekly tables use other
# column names.
WEEKLY_CSV_RENAME_MAP: Final = types.MappingProxyType(
    {
        "ReportingProductgroup": "domain_product_group",
        "DomainProductgroup": "domain_product_group",
        "SDA TOTAL TYPES": "sda_total_types",
        "ATTRIBUTE 1": "attribute_1",
        "ATTRIBUTE 2": "attribute_2",
        "ATTRIBUTE 3": "attribute_3",
        "ATTRIBUTE 4": "attribute_4",
        "ATTRIBUTE 5": "attribute_5",
        "Channel/Price Segment": "channel_or_price_segment",
        "BRAND": "brand",
        "Item": "item",
        "Period": "week",
        "Country": "country",
        "SALES VALUE <LC>": "sales_value_lc",
        "SALES UNITS": "sales_units",
        "UNW. DIST": "unw_dist",
        "WGT. DIST": "wgt_dist",
        "SELLING SHOPS": "selling_shops",
    }
)

# The weekly COPY INTO loads NULL for a column that is not in the file. Thus
# each weekly CSV file must have all of these columns.
WEEKLY_CSV_CANONICAL_COLUMNS: Final = types.MappingProxyType(
    {
        "ITEM": [
            "domain_product_group",
            "week",
            "brand",
            "item",
            "sda_total_types",
            "attribute_1",
            "attribute_2",
            "attribute_3",
            "attribute_4",
            "attribute_5",
            "country",
            "sales_value_lc",
            "sales_units",
            "unw_dist",
            "wgt_dist",
            "selling_shops",
        ],
        "BRAND": [
            "domain_product_group",
            "sda_total_types",
            "attribute_1",
            "attribute_2",
            "attribute_3",
            "attribute_4",
            "attribute_5",
            "channel_or_price_segment",
            "brand",
            "week",
            "country",
            "sales_value_lc",
            "sales_units",
            "unw_dist",
            "wgt_dist",
            "selling_shops",
        ],
    }
)

# The weekly tables declare these columns NOT NULL. A blank value would fail
# the COPY INTO for all countries.
WEEKLY_REQUIRED_VALUE_COLUMNS: Final = types.MappingProxyType(
    {
        "ITEM": [
            "domain_product_group",
            "week",
            "brand",
            "item",
            "sales_value_lc",
            "sales_units",
        ],
        "BRAND": [
            "domain_product_group",
            "week",
            "brand",
            "country",
            "sales_value_lc",
            "sales_units",
        ],
    }
)

# Weekly files use the same metric columns as monthly files.
WEEKLY_NUMERIC_COLUMNS: Final = MONTHLY_NUMERIC_COLUMNS

# Weekly periods look like "W44 26".
WEEKLY_PERIOD_PATTERN: Final = r"^W(0[1-9]|[1-4][0-9]|5[0-3]) \d{2}$"

PARTITIONS_DEF: Final = dagster.MonthlyPartitionsDefinition(
    start_date=datetime(2025, 2, 1),
    timezone="UTC",
    end_offset=1,  # <-- allows current month execution
)

WEEKLY_GROUP_NAME: Final = "gfk_weekly"
# Shared Snowflake stage for both weekly brand and item loads. The assets
# filter staged files by suffix (`_BRAND.csv` vs `_ITEM.csv`) during COPY INTO.
WEEKLY_STAGE_NAME: Final = "gfk_weekly_stage"
# Monthly loads do not use one shared stage. Each monthly dataset/table gets
# its own stage name derived from the target table name.
