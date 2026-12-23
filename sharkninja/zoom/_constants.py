"""In this module are constants shared within this package."""

import enum
from typing import Final

import dagster as dg
from sharkninja.common import division

ZOOM: Final = division.DomainName("zoom")
PAGE_SIZE: Final = "page_size"
TOTAL_RECORDS: Final = "total_records"
USER_ID: Final = "user_id"
BASE_URL: Final = "https://api.zoom.us"
VERSION: Final = "/v2"
DEFAULT_RETRY_POLICY = dg.RetryPolicy(max_retries=1, delay=7200)

# The configuration data sets run just after `user_train` (04:00, which
# takes 10-12 minutes) so that `queues` and `user_queues` land the same
# date, which a consumer joining them needs. 04:30 also sits in the
# quietest part of the day for configuration edits: the observed
# `last_modified_time` values cluster in US business hours, 14:00-19:00,
# with nothing between 04:00 and 06:00, so a snapshot taken here catches
# settled state rather than a half-finished change.
#
# All five share one cron. Each job's client is serial -- one page at a
# time -- so five together peak at roughly five requests per second
# against Zoom's 20-per-second contact-center limit. Spacing them apart
# bought nothing and only widened the window in which a change could
# land mid-collection.
CONFIG_SCHEDULE_CRON: Final = "30 4 * * *"


class MaxPageSize(enum.IntEnum):
    """Max page sizes, by Zoom API rate limit type."""

    HEAVY = 100
    MEDIUM = 300


class RateLimit(enum.IntEnum):
    """Per-second rate limits.

    See Zoom's documentation about its API rate limits
    <https://developers.zoom.us/docs/api/rate-limits/#zoom-contact-center-apis>.
    """

    MEDIUM = 20
    LIGHT = 40
