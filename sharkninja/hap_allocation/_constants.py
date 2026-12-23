"""Constants for the HAP allocation pipeline.

The load appends every extract, even where extracts overlap.
A deleted row has quantity 0.
"""

import datetime
from typing import Final

from sharkninja.common import constants, division

DOMAIN: Final = division.DomainName("hap_allocation")
GROUP_NAME: Final = str(DOMAIN)

BUCKET: Final = constants.SFTP_S3_BUCKET
# hap-prod is HAP prod. hap-dev and hap-test hold their other environments.
# HAP writes to To_SharkNinja. From_SharkNinja holds files that go to HAP.
PREFIX: Final = "hap-prod/To_SharkNinja/"
# The timestamp is the extract time, which orders files that overlap.
FILE_PATTERN: Final = r"^HAP_Allocation_Forecast_(\d{8}_\d{6})\.csv$"
FILE_TIMESTAMP_FORMAT: Final = "%Y%m%d_%H%M%S"
# The name is the UTC export time. A name this far after the upload is wrong,
# and its rows would win over the real extracts downstream.
MAX_NAME_CLOCK_SKEW: Final = datetime.timedelta(hours=1)

# Overlapping runs can both append the same file. Each deployment must set
# the limit of this pool to 1.
POOL: Final = "hap_allocation"

SCHEMA: Final = "HAP"
TABLE: Final = "HAP_ALLOCATION_FORECAST"
# Must match the name sf.write_pandas_to_temp_table gives its temp table.
STAGING_TABLE: Final = f"_STG_{TABLE}"
HISTORY_TABLE: Final = "_LOAD_HISTORY"

# The business key, in the order of the HAP report columns.
KEY_COLUMNS: Final = (
    "bu",
    "allocation_type",
    "period_type",
    "customer_code",
    "sku",
    "start_date",
)
QUANTITY_COLUMN: Final = "quantity"
LAST_UPDATED_COLUMN: Final = "last_updated_at"
REQUIRED_COLUMNS: Final = (*KEY_COLUMNS, QUANTITY_COLUMN, LAST_UPDATED_COLUMN)
SOURCE_FILE_COLUMN: Final = "_source_file"
SOURCE_FILE_AT_COLUMN: Final = "_source_file_at"

# The agreed format is ISO. HAP's maintenance report writes 27-Sep-2026.
# Parsed with the standard library, as pandas cannot hold dates after 2262.
START_DATE_FORMATS: Final = ("%Y-%m-%d", "%d-%b-%Y")
# Plain decimals only, so inf or exponents cannot get in. Quantities are
# whole numbers: the load casts to NUMBER(38, 0), which rounds a decimal.
QUANTITY_PATTERN: Final = r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$"

# HAP uploads at each even UTC hour. Half past gives the upload time to sync.
CRON_SCHEDULE: Final = "30 */2 * * *"
CRON_TIMEZONE: Final = "UTC"

# HAP sends no file when nothing changed. Only a silence over a weekend
# means the export stopped.
MAX_EXTRACT_AGE: Final = datetime.timedelta(hours=72)
FRESHNESS_CHECK: Final = "extracts_are_fresh"
