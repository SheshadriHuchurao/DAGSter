"""Constants for the Nubimetrics project. See nubimetrics.md for context."""

import dataclasses
from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("nubimetrics")
GROUP_NAME: Final = str(DOMAIN)
SCHEMA_NAME: Final = "NUBIMETRICS"

CATEGORIES_TABLE: Final = f"{SCHEMA_NAME}.CATEGORIES"
SALES_LISTINGS_TABLE: Final = f"{SCHEMA_NAME}.SALES_LISTINGS"

JSON_FILE_FORMAT: Final = f"{SCHEMA_NAME}.NUBIMETRICS_JSON_FORMAT"


# Stages are per market, not shared. The common helper that builds them issues
# CREATE OR REPLACE STAGE, and all five markets run concurrently inside one
# job, so a shared name would let one market drop the stage another market's
# COPY was still reading.
def categories_stage(site_id: str) -> str:
    """The entitlement stage name for one market."""
    return f"{SCHEMA_NAME}.CATEGORIES_STAGE_{site_id.upper()}"


def sales_listings_stage(site_id: str) -> str:
    """The listings stage name for one market."""
    return f"{SCHEMA_NAME}.SALES_LISTINGS_STAGE_{site_id.upper()}"


def sales_listings_load_buffer_table(site_id: str) -> str:
    """The MERGE load buffer for one market.

    Per market for the same reason as the stages: the script creates it with
    CREATE OR REPLACE TEMPORARY TABLE. Temporary tables are session-scoped, so
    two markets in separate runs could not actually collide, but keeping the
    name per market means a name in a log identifies the market.
    """
    return f"{SCHEMA_NAME}.SALES_LISTINGS_LOAD_BUFFER_{site_id.upper()}"


S3_PREFIX_CATEGORIES: Final = "nubimetrics/categories"
S3_PREFIX_SALES_LISTINGS: Final = "nubimetrics/sales_listings"
CATEGORIES_FILE_NAME: Final = "categories.json"
SALES_LISTINGS_FILE_NAME: Final = "sales_listings.json"

# Azure API Management fronts the vendor's service, hence the
# Ocp-Apim-Subscription-Key header below.
API_BASE_URL: Final = "https://am-apiservice-prod.azure-api.net"
CATEGORIES_ENDPOINT: Final = f"{API_BASE_URL}/corporateapi/api/v1/Categories"
SALES_LISTINGS_ENDPOINT: Final = (
    f"{API_BASE_URL}/corporateapi/api/v1/ItemsReport/Sales-Listings"
)

# Both headers are required on every call: X-Token identifies the Nubimetrics
# subscription, Ocp-Apim-Subscription-Key gets past the API Management gateway.
X_TOKEN_HEADER: Final = "X-Token"
SUBSCRIPTION_KEY_HEADER: Final = "Ocp-Apim-Subscription-Key"
# Sent as a request header, absent on the first call of a category.
CONTINUATION_TOKEN_HEADER: Final = "ContinuationToken"

SELLER_ID_PARAM: Final = "SellerId"
SITE_ID_PARAM: Final = "SiteId"
DATE_PARAM: Final = "Date"
CATEGORY_ID_PARAM: Final = "CategoryId"

# Record keys, shared by the JSON written to S3 and the COPY column lists.
SITE_ID_COLUMN: Final = "site_id"
CATEGORY_ID_COLUMN: Final = "category_id"
CATEGORY_NAME_COLUMN: Final = "category_name"
# The vendor sends categoryName and originalName separately. They match in
# every row observed so far, but they are distinct fields and a rename on
# either side would diverge them, so both are typed rather than assuming.
ORIGINAL_NAME_COLUMN: Final = "original_name"
# The category tree, as its own VARIANT column rather than only inside
# json_data - matching how the listings table gives period its own column.
PATH_FROM_ROOT_COLUMN: Final = "path_from_root"
REPORT_MONTH_COLUMN: Final = "report_month"
LISTING_ID_COLUMN: Final = "listing_id"
DATA_COLUMN: Final = "json_data"
# API call time, as opposed to _loaded_at (the COPY time, set in SQL).
RETRIEVED_AT_KEY: Final = "_retrieved_at"
# The MERGE tiebreak for a listing the vendor sends twice in one
# category-month; _retrieved_at is one value per run, so it cannot break the
# tie. Per category, since concurrent fetches make a global counter
# non-deterministic and a MERGE key always shares one category. Later wins.
SOURCE_ROW_KEY: Final = "_source_row"

# Fixed by the vendor, not a request parameter. Their documentation says 200;
# the live API returns 300. Used only by the fallback truncation heuristic and
# the blank-id sample floor.
PAGE_SIZE: Final = 300
# Documented burst limit is 10/second. 0.15s leaves ~6.7/second, a margin wide
# enough that a retry storm cannot cross the line.
MIN_REQUEST_INTERVAL_SECONDS: Final = 0.15
# Documented as "30.000 requests/day" - European notation, so thirty thousand.
MAX_DAILY_API_CALLS: Final = 30_000
# Has to fit two months of one market, since a run spans both when
# LOOKBACK_DAYS crosses a boundary. The largest market measured 350 calls a
# month, so ~700 for two. Five markets at this ceiling is ~12,550 against the
# 30,000/day cap, leaving over half for retries and an ad-hoc run. The cap is
# assumed account-wide, which is the conservative reading.
MAX_CALLS_PER_LISTINGS_RUN: Final = 2_500
# One unpaginated call. A separate budget keeps it off the listings allowance
# and bounds a retry loop. Deliberately below
# MIN_CALLS_BEFORE_ERROR_RATE_CHECK, so only the ceiling applies.
MAX_CALLS_PER_CATEGORIES_RUN: Final = 10
# The vendor's terms cap error responses at 5% of total requests, above which
# they may block access or add charges.
MAX_ERROR_RATE: Final = 0.05
# Below this many attempts one failure would exceed 5% on its own, so the
# error rate is not judged until the sample means something. RunBudget caps
# this by its own ceiling, so a budget smaller than this never judges at all.
MIN_CALLS_BEFORE_ERROR_RATE_CHECK: Final = 20
MAX_RETRIES: Final = 5
REQUEST_TIMEOUT_SECONDS: Final = 60
MAX_RETRY_WAIT_SECONDS: Final = 300
# An unkeyable listing is dropped, but above this share the cause is systemic
# - the id field is not named any casing _api reads - and dropping silently
# would load a fraction of the month while reporting success.
MAX_BLANK_LISTING_ID_RATE: Final = 0.01

# 96% of a run is spent waiting on the vendor (7.7s a call), so concurrency is
# the only lever. Pages within a category stay sequential - page N+1 needs the
# token that arrives with page N. 8 rather than 16 because the largest single
# category sets the floor anyway, and 8 workers is ~1 request/second per
# credential, far under the 10/second burst.
MAX_CONCURRENT_CATEGORIES: Final = 8
# Records waiting to be written, across all workers. Bounds memory: without a
# cap the fast categories would race ahead and the queue would hold a whole
# market-month, which is the thing streaming exists to avoid. 4 pages' worth.
RECORD_QUEUE_SIZE: Final = PAGE_SIZE * 4

# Guard against a continuation token that never clears: 500 pages is 100,000
# listings for one category-month, far past anything expected.
MAX_PAGES_PER_CATEGORY: Final = 500

DATE_FORMAT: Final = "%Y-%m-%d"

# The schedule's timezone, and the timezone every date in this module is
# reasoned in. UTC because the vendor's publish window is stated without
# one, so a fixed reference beats guessing theirs.
SCHEDULE_TIMEZONE: Final = "UTC"
# Must sit AFTER the vendor's daily publish or every run reads D-2. They
# confirmed "every afternoon" and are Argentine, so the window is taken to be
# roughly 18:00-21:00 UTC - inferred, not stated. 23:00 UTC is ~20:00 ART,
# past it, and still inside the same UTC day so the LOOKBACK_DAYS arithmetic
# is unaffected; it is also inside the SharkNinja workday.
SCHEDULE_BASE_HOUR_UTC: Final = 23
# One job covers all five markets, so there is nothing to stagger against.
SCHEDULE_MINUTE: Final = 0
# Each run covers the month it falls in, plus the month this many days earlier
# if that is a different one, so no boundary is crossed without the older month
# getting one more pass. The vendor confirmed a month completes the afternoon
# after it closes - superseding the day-four figure in their documentation - and
# is immutable thereafter, so the day-1 run already sees a final previous month
# and the rest is margin. A redundant pull is a no-op through the MERGE.
LOOKBACK_DAYS: Final = 3

# Days into a month during which an EMPTY open month is still credible: the
# vendor publishes the previous day's figures each afternoon, so the first days
# can legitimately hold nothing. Past this, an empty open month across every
# entitled category is likelier a parsing fault, and the check raises.
OPEN_MONTH_GRACE_DAYS: Final = 4

# The schedule follows the house rule, env_id.default_schedule_status, which is
# RUNNING everywhere but DEV. Safe to leave open: the vendor's allowlist covers
# the Dagster Cloud egress pool, so a deployed tick reaches the API rather than
# collecting a 403 nightly. Locally this changes nothing - env_id resolves DEV
# to STOPPED regardless.
SCHEDULES_ENABLED: Final = True


# The vendor's site code for each market, and the country that names its
# credentials. Canonical, so SiteConfig can reject a pair that disagrees rather
# than silently deriving another market's variable names from a typo.
SITE_COUNTRIES: Final[dict[str, str]] = {
    "MLA": "Argentina",
    "MLB": "Brazil",
    "MLC": "Chile",
    "MCO": "Colombia",
    "MLM": "Mexico",
}


@dataclasses.dataclass(frozen=True)
class SiteConfig:
    """One Mercado Libre site and the credential variables serving it.

    The vendor issues a separate seller id, token and subscription key per
    site, so a market is the natural unit of both configuration and failure.

    Only the three declared fields are stored. The asset prefix is derived
    from ``site_id`` and the credential variable names from ``country``, rather
    than either being passed in, so a config whose names disagree with its
    market cannot be built.

    Attributes:
        site_id: The Mercado Libre site code, e.g. ``MLA``. Drives asset and
            job names, and is what the vendor's API speaks.
        country: The market's country, e.g. ``Argentina``. Drives the
            credential variable names, matching the deployment secrets.
        expected_category_ids: The purchased category ids, used only as a
            drift baseline against what the Categories endpoint returns.
    """

    site_id: str
    country: str
    expected_category_ids: tuple[str, ...]

    def __post_init__(self) -> None:
        """Validation of the site-code and country pairing.

        Deriving the credential names from ``country`` stops a caller supplying
        them directly, but on its own it does not bind the country to the site
        code: ``SiteConfig("MLA", "Brazil", ...)`` would have been accepted and
        would have sent Brazilian credentials to the Argentine site, where the
        vendor validates the seller id against the token and answers 400. A typo
        in either field is now a construction error instead.
        """
        expected = SITE_COUNTRIES.get(self.site_id)
        if expected is None:
            raise ValueError(
                f"Unknown Mercado Libre site code {self.site_id!r}. Known "
                f"codes: {', '.join(sorted(SITE_COUNTRIES))}."
            )
        if expected != self.country:
            raise ValueError(
                f"Site {self.site_id} is {expected}, not {self.country!r}. The "
                f"country names this market's credential variables, so the "
                f"mismatch would resolve another market's token."
            )

    @property
    def asset_prefix(self) -> str:
        """The lowercased site code used in asset and job names."""
        return self.site_id.lower()

    @property
    def seller_id_env_var(self) -> str:
        """Name of the variable holding the seller id."""
        return f"{self._env_var_prefix}_SELLER_ID"

    @property
    def x_token_env_var(self) -> str:
        """Name of the variable holding the Nubimetrics token."""
        return f"{self._env_var_prefix}_X_TOKEN"

    @property
    def subscription_key_env_var(self) -> str:
        """Name of the variable holding the API Management subscription key."""
        return f"{self._env_var_prefix}_SUBSCRIPTION_KEY"

    @property
    def _env_var_prefix(self) -> str:
        """``NUBIMETRICS_{COUNTRY}``, the stem of all three variable names.

        Keyed on the country, not the site code, because that is how the
        deployment secrets are already named - NUBIMETRICS_ARGENTINA_X_TOKEN,
        not NUBIMETRICS_MLA_X_TOKEN. Asset and job names still use the site
        code, which is what the vendor's API speaks; only the variable names
        follow the deployment.
        """
        return f"NUBIMETRICS_{self.country.upper()}"


# The 16 purchased categories per market. Not secrets - entitlement config,
# and the Categories endpoint returns them anyway. Held here so a run can
# report drift between what was bought and what the token can still reach.
SITES: Final[tuple[SiteConfig, ...]] = (
    SiteConfig(
        "MLA",
        "Argentina",
        (
            "MLA125429",
            "MLA125430",
            "MLA126131",
            "MLA401457",
            "MLA409559",
            "MLA417325",
            "MLA4337",
            "MLA4340",
            "MLA43660",
            "MLA438291",
            "MLA438297",
            "MLA455125",
            "MLA455549",
            "MLA455869",
            "MLA4597",
            "MLA4598",
        ),
    ),
    SiteConfig(
        "MLB",
        "Brazil",
        (
            "MLB120235",
            "MLB120262",
            "MLB264715",
            "MLB277912",
            "MLB4337",
            "MLB438291",
            "MLB438297",
            "MLB439349",
            "MLB44076",
            "MLB44085",
            "MLB455125",
            "MLB455549",
            "MLB455869",
            "MLB5412",
            "MLB73062",
            "MLB9188",
        ),
    ),
    SiteConfig(
        "MLC",
        "Chile",
        (
            "MLC175499",
            "MLC178456",
            "MLC178457",
            "MLC180993",
            "MLC417325",
            "MLC4337",
            "MLC4340",
            "MLC43660",
            "MLC438291",
            "MLC438297",
            "MLC439832",
            "MLC440073",
            "MLC455125",
            "MLC455549",
            "MLC455869",
            "MLC4597",
        ),
    ),
    SiteConfig(
        "MCO",
        "Colombia",
        (
            "MCO115340",
            "MCO117971",
            "MCO117987",
            "MCO118002",
            "MCO166643",
            "MCO176770",
            "MCO180960",
            "MCO417325",
            "MCO4340",
            "MCO441118",
            "MCO442072",
            "MCO455125",
            "MCO455549",
            "MCO455869",
            "MCO4597",
            "MCO4598",
        ),
    ),
    SiteConfig(
        "MLM",
        "Mexico",
        (
            "MLM120089",
            "MLM120568",
            "MLM168332",
            "MLM171922",
            "MLM189700",
            "MLM193950",
            "MLM31572",
            "MLM31573",
            "MLM438291",
            "MLM438297",
            "MLM438599",
            "MLM455125",
            "MLM455549",
            "MLM455869",
            "MLM4597",
            "MLM4598",
        ),
    ),
)
