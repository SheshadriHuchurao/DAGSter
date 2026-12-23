"""In this module are constants shared within this package."""

from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("meli_vendor_performance")
GROUP_NAME: Final = str(DOMAIN)

# Names of the data sets. Each one is a Snowflake table and an S3 prefix.
PERIODS: Final = "periods"
SUMMARY_METRICS: Final = "summary_metrics"
PRODUCTS: Final = "products"

# The names of the environment variables which hold the credentials of the
# Mercado Libre application. Never log their values.
CLIENT_ID_ENV_VAR: Final = "MELI_CLIENT_ID"
CLIENT_SECRET_ENV_VAR: Final = "MELI_CLIENT_SECRET"

API_BASE_URL: Final = "https://api.mercadolibre.com"
TOKEN_PATH: Final = "/oauth/token"
REPORT_PATH: Final = "/fp/api-gateway/vendors/performance"

# Mercado Libre allows 20 requests a minute.
MIN_SECONDS_BETWEEN_REQUESTS: Final = 3.0
REQUEST_TIMEOUT_SECONDS: Final = 60
PAGE_SIZE: Final = 100
MAX_RETRIES: Final = 4
RETRYABLE_STATUSES: Final = frozenset({424, 429, 500, 502, 503, 504})
# The API answers 202 while it generates a report. The documentation gives no
# retry time, so the client polls for about 7 minutes.
POLL_SECONDS: Final = 15.0
MAX_POLLS: Final = 30

# The first week that the API returned in tests. The history limit is unknown.
PARTITION_START_DATE: Final = "2026-05-18"
TIMEZONE: Final = "America/Mexico_City"
# Day 0 is Sunday and day 1 is Monday. A weekly partition takes its name from
# its Monday.
MONDAY_DAY_OFFSET: Final = 1
# The report is for the week before the week that holds `date`. Ask with the
# Monday after the partition's week.
REQUEST_DATE_OFFSET_DAYS: Final = 7
# 2 is Tuesday. The schedule runs a day after the week closes.
SCHEDULE_DAY_OF_WEEK: Final = 2
SCHEDULE_HOUR: Final = 6
SCHEDULE_MINUTE: Final = 0
