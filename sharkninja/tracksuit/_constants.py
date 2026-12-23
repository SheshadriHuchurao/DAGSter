"""Constants for the Tracksuit brand tracking pipeline.

A run loads every figure whose date window ends at one monthly wave.
"""

import dataclasses
import datetime
from typing import Final

import dagster
from sharkninja.common import division

DOMAIN: Final = division.DomainName("tracksuit")
GROUP_NAME: Final = str(DOMAIN)
# The database comes from SNOWFLAKE_DATABASE through the shared resource.
SCHEMA_NAME: Final = "TRACKSUIT"
STAGE_NAME: Final = f"{SCHEMA_NAME}.TRACKSUIT_STAGE"
S3_PREFIX: Final = "tracksuit"

API_BASE_URL: Final = "https://api.gotracksuit.com/v2"
VIEWS_PATH: Final = "/category-views"
TOKEN_ENV_VAR: Final = "TRACKSUIT_SN_DE_API_TOKEN"


@dataclasses.dataclass(frozen=True)
class Endpoint:
    """One Tracksuit endpoint and the table that keeps its rows."""

    name: str
    table: str
    # The path after /category-views/{id}. Empty for the view metadata.
    path: str
    # Only funnel and funnel significance can return low-quality rows.
    minimum_indicator: bool = False
    # Profile excludes a brand that no respondent knows unprompted.
    # So profile can return fewer rows than expected.
    exact_rows: bool = True

    @property
    def table_name(self) -> str:
        """The table name, qualified by the schema."""
        return f"{SCHEMA_NAME}.{self.table}"


CATEGORY_VIEWS: Final = Endpoint("category_views", "CATEGORY_VIEWS", "")
CATEGORY_VIEW_DETAILS: Final = Endpoint(
    "category_view_details", "CATEGORY_VIEW_DETAILS", ""
)
FUNNEL: Final = Endpoint("funnel", "FUNNEL", "/funnel", minimum_indicator=True)
FUNNEL_SIGNIFICANCE: Final = Endpoint(
    "funnel_significance",
    "FUNNEL_SIGNIFICANCE",
    "/funnel/significance",
    minimum_indicator=True,
)
CONVERSION_SIGNIFICANCE: Final = Endpoint(
    "conversion_significance",
    "CONVERSION_SIGNIFICANCE",
    "/conversion/significance",
)
STATEMENTS: Final = Endpoint("statements", "STATEMENTS", "/statements")
PROFILE: Final = Endpoint("profile", "PROFILE", "/profile", exact_rows=False)

# Tracksuit has no SharkNinja survey data before this wave.
FIRST_WAVE: Final = datetime.date(2026, 4, 1)
# The longest pooled window for statements and profile, in waves.
MAX_WINDOW_WAVES: Final = 12
# Twelve waves cover year on year. The cap keeps the calls of a wave bounded.
MAX_PAIR_DISTANCE: Final = 12
FUNNEL_SMOOTHINGS: Final = tuple(f"{months}mo" for months in range(1, 13))
SIGNIFICANCE_SMOOTHINGS: Final = ("1mo", "3mo")
# Statements per sub-category, pooled over the latest 6 and 3 waves.
SUBC_WINDOW_WAVES: Final = (6, 3)
SUBC_DIMENSION: Final = "SUBC"
# Profile rows have one value per dimension, except this one.
PROFILE_EXCLUDED_DIMENSION: Final = "account_brand_persona"
# The lowest sample quality. The calls then include every row.
MINIMUM_INDICATOR: Final = "INSUFFICIENT"

# The limit is 5 requests a second for each Tracksuit user.
# All environments share one user, so two runs must not overlap.
REQUESTS_PER_SECOND: Final = 3.0
WORKERS: Final = 6
MAX_ATTEMPTS: Final = 5
# A schedule tick has about 60 seconds. Two attempts of 20 seconds fit in it.
PROBE_ATTEMPTS: Final = 2
PROBE_TIMEOUT_SECONDS: Final = 20
REQUEST_TIMEOUT_SECONDS: Final = 60
MAX_BACKOFF_SECONDS: Final = 30.0
# The cap stops a paging loop if the API repeats a cursor.
MAX_PAGES: Final = 100

# One partition per wave. A wave shows after its month ends.
PARTITIONS_DEF: Final = dagster.MonthlyPartitionsDefinition(
    start_date=FIRST_WAVE.isoformat(), timezone="UTC", end_offset=0
)
# Each deployment must set the limit of this pool to 1, so two runs never
# share the rate limit of the one Tracksuit user.
POOL: Final = "tracksuit_api"
# Weekly. The release day of a wave is not known.
SCHEDULE_CRON: Final = "0 10 * * 1"
SCHEDULE_TIMEZONE: Final = "UTC"
TOKEN_EXPIRY_WARNING_DAYS: Final = 30
