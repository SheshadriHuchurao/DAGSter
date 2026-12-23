"""Constants for the OpenAI Ads insights project."""

import dataclasses
import datetime
import pathlib
from typing import Final

from sharkninja.common import division, env_id

DOMAIN: Final = division.DomainName("openai_ads")
GROUP_NAME: Final = str(DOMAIN)
SCHEMA_NAME: Final = "OPENAI_ADS"

JSON_FILE_FORMAT: Final = f"{SCHEMA_NAME}.OPENAI_ADS_JSON_FORMAT"
AD_INSIGHTS_FILE_NAME: Final = "ad_insights.json.gz"
# Hyphens, not colons, because colons can need special handling in S3 keys.
S3_RUN_STAMP_FORMAT: Final = "%Y-%m-%dT%H-%M-%SZ"


@dataclasses.dataclass(frozen=True)
class AdAccount:
    """Naming and key lookup for one OpenAI Ads account.

    Each API key gives access to one ad account. The account must bill in
    ``currency_code``.
    """

    code: str
    currency_code: str

    @property
    def slug(self) -> str:
        """Lower-case account code, used in asset names and S3 prefixes."""
        return self.code.lower()

    @property
    def api_key_env_var(self) -> str:
        """NAME of the env var holding this account's Ads API key."""
        return f"OPENAI_ADS_API_KEY_{self.code}"

    @property
    def stage(self) -> str:
        """Snowflake external stage pointing at the account's S3 prefix."""
        return f"{SCHEMA_NAME}.AD_INSIGHTS_{self.code}_STAGE"

    @property
    def table(self) -> str:
        """The account's insights table, one row per ad per day."""
        return f"{SCHEMA_NAME}.AD_INSIGHTS_DAILY_{self.code}"

    @property
    def s3_prefix(self) -> str:
        """Environment-scoped S3 key prefix for the account's insight files.

        Local and branch runs never write next to production files.
        """
        return pathlib.PurePosixPath(
            env_id.path, "openai_ads", f"ad_insights_{self.slug}"
        ).as_posix()

    @property
    def asset_name(self) -> str:
        """Name of the asset that loads the account's insights table.

        An asset op and a job cannot share a name in one code location.
        """
        return f"openai_ads_ad_insights_daily_{self.slug}"


AD_ACCOUNTS: Final = (
    AdAccount("UK", "GBP"),
    AdAccount("US", "USD"),
    AdAccount("CA", "CAD"),
    AdAccount("MX", "MXN"),
    # These accounts do not bill in local currency. The API reports GBP for
    # FR and DE, and USD for PL.
    AdAccount("FR", "GBP"),
    AdAccount("DE", "GBP"),
    AdAccount("PL", "USD"),
)

API_BASE_URL: Final = "https://api.ads.openai.com/v1"
AD_ACCOUNT_ENDPOINT: Final = f"{API_BASE_URL}/ad_account"
AD_ACCOUNT_INSIGHTS_ENDPOINT: Final = f"{API_BASE_URL}/ad_account/insights"
# Cloudflare in front of the API can reject a default library User-Agent
# (error 1010).
USER_AGENT: Final = "sharkninja-data-platform"
PAGE_SIZE: Final = 2000  # The API maximum.
REQUEST_TIMEOUT_SECONDS: Final = 60
MAX_RETRIES: Final = 5
RETRY_BACKOFF_FACTOR_SECONDS: Final = 2
RETRY_BACKOFF_CAP_SECONDS: Final = 60
RETRYABLE_STATUS_CODES: Final = (408, 429, 500, 502, 503, 504)

AGGREGATION_LEVEL: Final = "ad"
TIME_GRANULARITY: Final = "daily"
# Without it, an ad-day later restated to zero impressions drops out of the
# response and keeps its old metrics, since the MERGE never deletes.
INCLUDE_ZERO_IMPRESSION_ITEMS: Final = "zero_impression_items"
INSIGHT_FIELDS: Final = (
    "metadata.readable_time",
    "metadata.timezone",
    "ad_account.id",
    "ad_account.name",
    "campaign.id",
    "campaign.name",
    "campaign.status",
    "ad_group.id",
    "ad_group.name",
    "ad_group.status",
    "ad.id",
    "ad.name",
    "ad.title",
    "ad.status",
    "ad.review_status",
    "ad.impressions",
    "ad.clicks",
    "ad.spend",
    "ad.ctr",
    "ad.cpc",
    "ad.cpm",
    "ad.conversions",
    "ad.cpa",
    "ad.post_click_cvr",
    "ad.order_created_attributed_sales",
    "ad.order_created_attributed_sales_currency",
    "ad.order_created_roas",
)

# Set explicitly, because OpenAI changed the API defaults before.
ATTRIBUTION_WINDOW_DAYS: Final = 30
VIEW_THROUGH_ATTRIBUTION_WINDOW_DAYS: Final = 1
ATTRIBUTION_TIME_BASIS: Final = "ad_event_time"

# The API credits a conversion to the day of the click. Thus, a day can
# change during the click window and the processing days after it.
CONVERSION_PROCESSING_DAYS: Final = 5
RESTATEMENT_DAYS: Final = ATTRIBUTION_WINDOW_DAYS + CONVERSION_PROCESSING_DAYS
# A first load (empty table) reads all that the API serves: five years back,
# but not before SALES_FIELDS_START_DATE.
MAX_HISTORY_YEARS: Final = 5
# 365-day years keep leap days inside the five-year bound.
DAYS_PER_YEAR: Final = 365
MAX_HISTORY_DAYS: Final = MAX_HISTORY_YEARS * DAYS_PER_YEAR
# A request with conversion or sales metrics may span at most 365 days, so a
# longer range is read as consecutive requests.
MAX_REQUEST_DAYS: Final = 365
# Undocumented: with the order_created sales fields, the API rejects any
# earlier date with HTTP 400. No account here delivered before this date.
SALES_FIELDS_START_DATE: Final = datetime.date(2026, 4, 15)

# 07:00 New York is after midnight in every account's timezone, so the
# previous local day is complete for every account.
SCHEDULE_CRON: Final = "0 7 * * *"
TIMEZONE: Final = "America/New_York"
