"""Constants are required for Oracle ATP database to extract data"""

import os
from datetime import datetime
from typing import Final

import dagster
from sharkninja.common import division

ORACLE_SCHEMA = os.getenv("ORACLE_ATP_SCHEMA")
LINE_STATUS_RELATION: Final = "VW_FO_LINE_STATUS_COMBINED"
UPDATE_DATE: Final = "UPDATE_DATE"
RELATIONS_HAVING_PRIMARY_KEY: Final = (
    "VW_FO_STATUS_COMBINED",
    LINE_STATUS_RELATION,
)
# The DDLs keep the time of day, so each hourly run reads again only the rows
# at the high-water mark, not the whole day.
TIMESTAMP_WATERMARK_COLUMNS: Final = {
    "XXSN_UI_EDI_945_HDR_TBL": "LAST_UPDATED_DATE",
    "XXSN_TRANSFER_ORDERS_UI_STG": "LAST_UPDATED_DATE",
    # Oracle archives a row after its last update, so only ARCH_DATE finds
    # rows archived since the previous load.
    "XXSN_INV_SHIPMENT_UI_ARCH": "ARCH_DATE",
}
# When one of those tables is empty, the load starts here, before any of
# their rows, so the first load takes the full history.
FULL_HISTORY_START: Final = "2000-01-01T00:00:00Z"
ORACLE_TABLE_NAMES = [
    "XXSN_ALLOCATION_REDIRECTION_COLL_TBL",
    "XXSN_DS_ORDER_SHIP_DETAILS_TBL",
    "XXSN_DS_ORDER_DETAILS_TBL",
    "XXSN_UI_STOCK_ADJ_TBL",
    "XXSN_INV_SHIPMENT_UI_STG",
    "XXSN_UI_CUST_ALLOCATION_STG",
    *TIMESTAMP_WATERMARK_COLUMNS,
    # The following relations are views, notwithstanding the constant's name.
    *RELATIONS_HAVING_PRIMARY_KEY,
]

ORACLE_ATP: Final = division.DomainName("oracle_atp")

SCHEDULE_CRON: Final = "5 * * * *"

PARTITIONS_DEF: Final = dagster.HourlyPartitionsDefinition(
    # Setting `end_offset=1` allows the file having the current date in its name
    start_date=datetime(2025, 2, 1, 0, 0),
    timezone="UTC",
    minute_offset=1,
)
