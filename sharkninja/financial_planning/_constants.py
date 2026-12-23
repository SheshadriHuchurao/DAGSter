"""In this module are constants shared within this package."""

import datetime
from typing import Final

from sharkninja.common import division

FINANCIAL_PLANNING: Final = division.DomainName("financial_planning")

# table names
FPO_SUPPLIER: Final = "fpo_supplier"
FPO_SUPPLIER_ALLOCATION: Final = "fpo_supplier_allocation"
SRM_ITEM_COST: Final = "srm_item_cost"
NA_RETAIL_SALES_VOLUME: Final = "na_retail_sales_volume"
NA_DIRECT_SALES_VOLUME: Final = "na_direct_sales_volume"
EMEA_SALES_VOLUME: Final = "emea_sales_volume"
LATAM_SALES_VOLUME: Final = "latam_sales_volume"
GLOBAL_TEMPORARY_DISCOUNT: Final = "global_temporary_discount"
CONTAINER_QUANTITY: Final = "container_quantity"
NON_SRM_ITEM_COST: Final = "non_srm_item_cost"

# The SFTP workbooks arrive monthly, so a longer gap between loads of a table
# means a missed delivery.
WORKBOOK_DELIVERY_GAP: Final = datetime.timedelta(days=35)
