"""Constants for the Kyra module: the TikTok Shop export to Kyra's bucket,
and the social posts ingestion from it.
"""

from typing import Final, NamedTuple

import dagster
from sharkninja.common import division

DOMAIN: Final = division.DomainName("kyra")
GROUP_NAME: Final = str(DOMAIN)
SCHEDULE_CRON: Final = "0 * * * *"
TIMEZONE: Final = "America/New_York"
BUCKET: Final = "sn-prod-kyra-data"
S3_PREFIX: Final = "tiktok_shop_video_performance"
SOURCE_TABLE: Final = "PROD.DATA_STORE.TIKTOK_SHOP_VIDEO_PERFORMANCE"

# --- Social posts ingestion ------------------------------------------------

# Kyra uploads each file by :58 past the hour (median :41), so a run on the
# hour finds it.
PROD_INGEST_CRON: Final = "0 * * * *"
STAGING_INGEST_CRON: Final = "0 */4 * * *"

# Kyra's exports. Our own exports under prod/ share the bucket, so the run
# reads only this prefix.
EXPORT_PREFIX: Final = "kyra-exports"
# Hourly names end -HHMM; the first exports (May-June 2026) were daily.
# Anything else under the prefix is a one-off pull or a checkpoint part.
EXPORT_FILE_PATTERN: Final = (
    r"^sharkninja_full_export_(\d{4}-\d{2}-\d{2})(?:-(\d{4}))?\.csv$"
)
EXPORT_KEY_PREFIX: Final = f"{EXPORT_PREFIX}/sharkninja_full_export_"

STAGE_NAME: Final = "kyra_exports"
FILE_FORMAT_NAME: Final = "kyra_export_csv"

# Files are ~1.6 GB each. Each batch commits on its own, so a long run
# (the first load, ~6 h) that stops keeps what it loaded.
COPY_BATCH_SIZE: Final = 100
# Local and branch runs load only the newest files not loaded yet.
NON_PROD_MAX_FILES: Final = 3
# The header is under 2 KB; one ranged read gets it without the whole file.
HEADER_READ_BYTES: Final = 65_536
# The run reports a loaded file that changed in S3 by more than this. It
# does not reload it. S3 and Snowflake round the modified time differently.
REUPLOAD_TOLERANCE_SECONDS: Final = 1
# The run reports names that look like exports but fail the pattern only
# while they are recent. Then the one-off pulls from June do not warn.
UNEXPECTED_FILE_LOOKBACK_DAYS: Final = 7

# Dagster retries the step on transient failures (network, Snowflake).
# It does not retry a file that Snowflake rejects. The next run tries it.
INGEST_RETRY_POLICY: Final = dagster.RetryPolicy(
    max_retries=2,
    delay=60,
    backoff=dagster.Backoff.EXPONENTIAL,
)

# Normal upload gaps reach 4 h (to 2026-11-02). Over 5 h, files stopped.
MAX_HOURS_STALE: Final = 5
# Each file is a full snapshot, so a sharp drop means a truncated export.
MIN_ROW_RATIO: Final = 0.9


class Feed(NamedTuple):
    """One Kyra bucket and the Snowflake table it loads into."""

    asset_name: str
    bucket: str
    schema: str
    table: str
    checked: bool  # Staging files arrive in irregular batches, so no checks.
    cron: str  # In America/New_York.
    # dbt reads both tables the same way. This table also gets the columns
    # of this (schema, table), left empty.
    columns_from: tuple[str, str] | None = None


_PROD_FEED: Final = Feed(
    asset_name="social_media_posts",
    bucket=BUCKET,
    schema="KYRA",
    table="SOCIAL_MEDIA_POSTS",
    checked=True,
    cron=PROD_INGEST_CRON,
)
FEEDS: Final = (
    _PROD_FEED,
    Feed(
        asset_name="social_media_posts_test",
        bucket="sn-test-kyra-data",
        schema="KYRA_TEST",
        table="SOCIAL_MEDIA_POSTS_TEST",
        checked=False,
        cron=STAGING_INGEST_CRON,
        # dbt reads both tables the same way. Kyra's test files can lack
        # columns that prod has, so the test table gets them too.
        columns_from=(_PROD_FEED.schema, _PROD_FEED.table),
    ),
)
