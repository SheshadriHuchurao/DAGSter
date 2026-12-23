"""Constants for the Northbeam orders export module."""

import datetime
from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("northbeam")
GROUP_NAME: Final = str(DOMAIN)
COMPUTE_KIND: Final = "Northbeam"

SOURCE_TABLE: Final = "DATA_SHARE.NORTHBEAM_SHARE.D2C_UNITED_STATES_ORDERS"
ORDERS_QUERY: Final = "select_orders"

# The export does not send orders bought before this date. The share holds
# incomplete volume before it.
HISTORY_START_DATE: Final = "2023-06-01"
# The share stamps each purchase at 23:59:59 in this zone.
TIMEZONE: Final = "America/New_York"
# Northbeam needs at least 8 sends a day.
SCHEDULE_CRON: Final = "0 */3 * * *"
# Overlapping runs can upsert an older copy of an order over a newer one. Each
# deployment must set the limit of this pool to 1.
POOL: Final = "northbeam_orders"

# A dbt run sets modified_at before it commits. Each run reads back this far
# from the watermark to get rows from a late commit.
MODIFIED_AT_OVERLAP: Final = datetime.timedelta(hours=1)
# Renaming this key loses the stored watermark, so the next run resends all
# orders.
HIGH_WATERMARK_KEY: Final = "high_watermark"
# A watermark applies only to the Northbeam host and client that received the
# orders.
DESTINATION_KEY: Final = "destination"

API_KEY_ENV_VAR: Final = "NORTHBEAM_API_KEY"
DATA_CLIENT_ID_ENV_VAR: Final = "NORTHBEAM_DATA_CLIENT_ID"
# UAT accepts the same payloads but excludes them from attribution, so each
# deployment sets the host.
BASE_URL_ENV_VAR: Final = "NORTHBEAM_BASE_URL"
ORDERS_PATH: Final = "orders"

ORDERS_PER_REQUEST: Final = 500
PROGRESS_LOG_INTERVAL_SECONDS: Final = 60.0
REQUEST_TIMEOUT_SECONDS: Final = 120
MAX_ATTEMPTS_PER_BATCH: Final = 5
INITIAL_BACKOFF_SECONDS: Final = 2.0
MAX_BACKOFF_SECONDS: Final = 60.0
# Northbeam allows 30 MB of request body in each 60-second window.
RATE_LIMIT_WINDOW_SECONDS: Final = 60.0
# The rate window is 60 seconds, so a much longer Retry-After is unusable.
MAX_RETRY_AFTER_SECONDS: Final = 300
# These statuses can clear on their own. Any other status, such as 400 or 501,
# fails the batch at once, without using the attempts.
RETRYABLE_STATUS_CODES: Final = frozenset({429, 500, 502, 503, 504})
# The alpha-3 codes that select_orders.sql maps to. Extend both together.
COUNTRY_CODES: Final = frozenset({"USA", "CAN"})
# The Orders API rejects the whole batch when one order lacks one of these.
REQUIRED_FIELDS: Final = (
    "order_id",
    "customer_id",
    "time_of_purchase",
    "currency",
    "purchase_total",
    "tax",
    "shipping_cost",
    "products",
)
REQUIRED_PRODUCT_FIELDS: Final = ("id", "name", "quantity", "price")
REQUIRED_REFUND_FIELDS: Final = (
    "product_id",
    "quantity",
    "refund_amount",
    "refund_cost",
    "refund_made_at",
)
REQUIRED_ADDRESS_FIELDS: Final = ("zip", "country_code")
