"""Constants for the Bazaarvoice reviews project."""

import dataclasses
from typing import Final

from sharkninja.common import division, env_id

DOMAIN: Final = division.DomainName("bazaarvoice")
GROUP_NAME: Final = str(DOMAIN)
SCHEMA_NAME: Final = "BAZAARVOICE_REVIEWS"


@dataclasses.dataclass(frozen=True)
class Region:
    """Naming and credential lookup for one Bazaarvoice regional display.

    Each region is a separate Bazaarvoice display with its own passkey and its
    own product catalog, so each one lands in its own Snowflake table.
    """

    code: str

    @property
    def slug(self) -> str:
        """Lower-case region code, used in asset names and S3 prefixes."""
        return self.code.lower()

    @property
    def table(self) -> str:
        """Fully-schema-qualified target table for the region."""
        return f"{SCHEMA_NAME}.REVIEWS_{self.code}"

    @property
    def landing_table(self) -> str:
        """Transient table the stage is copied into before the MERGE."""
        return f"{SCHEMA_NAME}.REVIEWS_{self.code}_LANDING"

    @property
    def stage(self) -> str:
        """Snowflake external stage pointing at the region's S3 prefix."""
        return f"{SCHEMA_NAME}.REVIEWS_{self.code}_STAGE"

    @property
    def removed_table(self) -> str:
        """Session table that lists the rows a run is about to flag."""
        return f"{SCHEMA_NAME}.REVIEWS_{self.code}_REMOVED"

    @property
    def s3_prefix(self) -> str:
        """Environment-scoped S3 key prefix for the region's review files.
        A local or branch run never touches production's files."""
        return "/".join(
            part
            for part in (
                # as_posix: a Windows path has a backslash, and Snowflake
                # reads it as an escape in the stage URL.
                env_id.path.as_posix().strip("/"),
                f"bazaarvoice/reviews_{self.slug}",
            )
            if part
        )

    @property
    def local_dir(self) -> str:
        """Local scratch directory for downloaded review pages."""
        return f"bazaarvoice_reviews_{self.slug}"

    @property
    def api_key_env_var(self) -> str:
        """NAME of the env var holding this region's passkey."""
        return f"BAZAARVOICE_API_KEY_{self.code}"

    @property
    def asset_name(self) -> str:
        """The region's asset. The name is the old load asset, so its
        partition history stays."""
        return f"bazaarvoice_load_reviews_{self.slug}_to_snowflake"


REGIONS: Final = (Region("EU"), Region("US"), Region("CA"), Region("MX"))

# API configuration
API_BASE_URL: Final = "https://api.bazaarvoice.com"
REVIEWS_ENDPOINT: Final = f"{API_BASE_URL}/data/reviews.json"
PRODUCTS_ENDPOINT: Final = f"{API_BASE_URL}/data/products.json"
API_VERSION: Final = "5.4"

# The Conversations API rejects Limit above 100 and Offset above 300000.
PAGE_SIZE: Final = 100
MAX_OFFSET: Final = 300000

# Retry policy for the HTTP client.
MAX_RETRIES: Final = 5
REQUEST_TIMEOUT_SECONDS: Final = 60

# Rate limiting is per API key, per minute. The keys report an allotment of
# 3000 QPM / 50 QPS, but these are DISPLAY keys the storefronts also use, so
# the pipeline paces itself well below the ceiling rather than starving the
# live sites. Exceeding it returns HTTP 200 with an error body, not a 429.
MAX_REQUESTS_PER_MINUTE: Final = 1200
RATE_LIMIT_BACKOFF_CAP_SECONDS: Final = 60

# Reviews cannot be queried in bulk: any query against a syndicating display
# must carry a ProductId/AuthorId/CategoryAncestorId/SubmissionId/Id EQ filter,
# so every run walks the region's product catalog.
PRODUCT_FETCH_WORKERS: Final = 8
# Products are submitted in batches so a failure cannot leave thousands of
# queued requests still hitting the API.
PRODUCT_FETCH_BATCH_SIZE: Final = 200
REVIEWS_PER_FILE: Final = 5000

# Landing rows are deleted by run id; this prunes anything a crashed run left.
LANDING_RETENTION_DAYS: Final = 7

# A marker row with this key names a page that a run pulled in full. The SQL
# in stage_removed_reviews.sql reads the same key.
RECONCILED_PRODUCT_KEY: Final = "_ReconciledProductId"
# A marker with this key set names a product that left the catalog. Its id
# comes from Snowflake, so it does not hold the catalog spelling.
ABSENT_PRODUCT_KEY: Final = "_AbsentFromCatalog"
# A count that the API omits, or sends as null or as text that is not a
# number. A pull with an unknown total fails, and the check pulls the page.
UNKNOWN_COUNT: Final = -1
# A new or removed review moves rows between pages during a pull. The run
# tries the pull again, then skips the page.
COMPLETE_PULL_ATTEMPTS: Final = 2
# Rows per batch when the run reads every page's count. The batches go
# through a spool file, so 10,000 rows bound memory, not the page count.
PAGE_COUNT_BATCH_SIZE: Final = 10000
# The key of one row: review_id, product_id and reference_sku.
ReviewKey = tuple[str, str, str]
# Rows per DELETE when the run removes rows from the list to flag. The
# batch keeps each statement small.
UNSTAGE_BATCH_SIZE: Final = 1000
# A run fails before it flags more than this share of the region's rows. A
# share this large points to an API fault, not to removed reviews.
MAX_FLAGGED_FRACTION: Final = 0.05
# The share is near zero for a small table, such as a dev copy, so the cap
# never goes below this many rows.
MIN_FLAGGED_ROWS_CAP: Final = 100
# A check fails when it skips more than this share of the pages it pulls,
# and at least MIN_SKIPPED_PAGES. The failure raises the run alert.
MAX_SKIPPED_FRACTION: Final = 0.5
MIN_SKIPPED_PAGES: Final = 10

# Partition / schedule
# 2019 onwards, the full retrievable history. A catalog scan of all four
# displays found nothing last-modified before 2019, so earlier months would
# only cost an empty scan. History loads through these same assets: a Dagster
# backfill over a range materializes as one run under BackfillPolicy.single_run,
# so the whole span costs one catalog scan rather than one per day.
#
# The API filters on LastModificationTime, which is always at or after a
# review's SubmissionTime, so this captures every review submitted since 2019
# plus older ones edited or syndicated since. Downstream can narrow on
# submission_time; it can never be short of a review from the window.
PARTITION_START_DATE: Final = "2019-01-01"
TIMEZONE: Final = "UTC"
DATE_FORMAT: Final = "%Y-%m-%d"
# The six pulls each day, as (hour, minute) in UTC, before the region stagger.
PULL_TIMES: Final = ((0, 15), (5, 0), (11, 15), (14, 15), (17, 15), (20, 15))
# EU pulls at :20, not :15. BV publishes review changes at about :15 to :18,
# and the EU check then read pages mid-change and failed on the skips.
REGION_PULL_TIMES: Final = {
    "EU": ((0, 20), (5, 0), (11, 20), (14, 20), (17, 20), (20, 20)),
}
# The pulls at these hours load the previous day, so that day closes.
PREVIOUS_DAY_PULL_HOURS: Final = frozenset({0, 5})
# The Sunday 05:00 pull checks every page. It finds a page that gained one
# review and lost another, which a count cannot show.
FULL_REFRESH_WEEKDAY: Final = 6
FULL_REFRESH_HOUR: Final = 5
# Minutes between each region's schedule, so four full catalog walks do not
# start against the API at the same instant.
SCHEDULE_STAGGER_MINUTES: Final = 10
# Dagster stops a scheduled run that hangs, so the next ticks can run.
SCHEDULED_RUN_MAX_SECONDS: Final = 6 * 60 * 60
# Dagster stops a run that runs longer than this tag's seconds.
MAX_RUNTIME_TAG: Final = "dagster/max_runtime"
MODE_TAG: Final = "bazaarvoice/mode"
