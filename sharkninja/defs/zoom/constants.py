from typing import Final

from dlt.common.configuration.specs.runtime_configuration import (
    RuntimeConfiguration,
)
from dlt.sources.helpers.rest_client.paginators import (
    JSONResponseCursorPaginator,
)

import dagster as dg

BASE_URL: Final = "https://api.zoom.us/"
ACCESS_TOKEN_URL: Final = f"{BASE_URL}/oauth/token"
VERSION: Final = "v2"
PAGINATOR: Final = JSONResponseCursorPaginator(
    cursor_path="next_page_token", cursor_param="next_page_token"
)
RUNTIME_CONFIG: Final = RuntimeConfiguration(
    http_show_error_body=True, log_level="WARNING"
)
DEFAULT_MAX_TABLE_NESTING: Final = 0
PAGE_SIZE: Final = 100

DAILY_PARTITIONS_DEF = dg.DailyPartitionsDefinition(start_date="2025-06-01")
DEFAULT_RETRY_POLICY = dg.RetryPolicy(max_retries=1, delay=7200)
FLAKEY_RETRY_POLICY = dg.RetryPolicy(
    max_retries=3, delay=3600, backoff=dg.Backoff.LINEAR
)
