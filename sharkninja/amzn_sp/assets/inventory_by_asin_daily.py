"""This module contains daily ASIN-level inventory Dagster assets.

The report type is documented by Amazon
<https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#vendor-inventory-report>.
"""

from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.amzn_sp import _reports_api
from sharkninja.amzn_sp.assets import _common
from sharkninja.common import constants

_DATA_SET_DEF: Final = _common.define_data_set("inventory_by_asin_daily")
_INVENTORY_UPLOAD_SPEC: Final = _common.DailyUploadSpec(
    report_type=_reports_api.ReportType.INVENTORY,
    document_key="inventoryByAsin",
    scalar_field_names=(
        "sourceableProductOutOfStockRate",
        "procurableProductOutOfStockRate",
        "openPurchaseOrderUnits",
        "receiveFillRate",
        "averageVendorLeadTimeDays",
        "sellThroughRate",
        "unfilledCustomerOrderedUnits",
        "vendorConfirmationRate",
        "netReceivedInventoryUnits",
        "sellableOnHandInventoryUnits",
        "unsellableOnHandInventoryUnits",
        "aged90PlusDaysSellableInventoryUnits",
        "unhealthyInventoryCost",
        "unhealthyInventoryUnits",
        "uft",
    ),
    dict_field_names=(
        "netReceivedInventoryCost",
        "sellableOnHandInventoryCost",
        "unsellableOnHandInventoryCost",
        "aged90PlusDaysSellableInventoryCost",
    ),
)


@dagster.asset(compute_kind=constants.S3, **_common.DAILY_ASSET_ATTRIBUTES)
def inventory_by_asin_daily_s3(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Daily inventory data in a compressed CSV format in an S3 bucket."""
    _common.upload_daily_records_to_s3(
        context,
        s3_resource,
        _DATA_SET_DEF,
        _INVENTORY_UPLOAD_SPEC,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[inventory_by_asin_daily_s3],
    **_common.DAILY_ASSET_ATTRIBUTES,
)
def inventory_by_asin_daily_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Daily ASIN-level inventory data in a Snowflake table."""
    _common.merge_partitions_into_table(
        context, s3_resource, snowflake, _DATA_SET_DEF
    )
