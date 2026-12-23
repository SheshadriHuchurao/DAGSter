"""Constants that every vendor_email feed shares."""

import datetime
import re
from typing import Final

import dagster
from sharkninja.common import division

DOMAIN: Final = division.DomainName("vendor_email")

# Characters outside this set are awkward in an S3 key or a SQL literal.
UNSAFE_KEY_CHARS: Final = re.compile(r"[^A-Za-z0-9._-]")

# --- Mailbox -------------------------------------------------------------
MAILBOX_UPN: Final = "smarketing@sharkninja.com"
ALIAS_PREFIX: Final = "smarketing+"
ALIAS_DOMAIN: Final = "@sharkninja.com"
# The SEKO module's app registration: its Mail.ReadWrite role reaches this
# mailbox, so the two modules share one app and one set of variables.
GRAPH_TENANT_ID_VAR: Final = "SEKO_GRAPH_TENANT_ID"
GRAPH_CLIENT_ID_VAR: Final = "SEKO_GRAPH_CLIENT_ID"
GRAPH_CLIENT_SECRET_VAR: Final = "SEKO_GRAPH_CLIENT_SECRET"

# A rolling window skips old mail when the sensor stops, so the date is
# fixed. It must not be in the future: the partitions start here.
SENSOR_START_DATE: Final = datetime.datetime(
    2026, 10, 26, tzinfo=datetime.timezone.utc
)

# Received date, in UTC. `end_offset=1` admits today's partition.
PARTITIONS: Final = dagster.DailyPartitionsDefinition(
    start_date=SENSOR_START_DATE.date().isoformat(),
    end_offset=1,
    timezone="UTC",
)

# --- Sensor --------------------------------------------------------------
SENSOR_NAME: Final = "vendor_email_sensor"
FRESHNESS_SENSOR_NAME: Final = "vendor_email_freshness_sensor"
# Content-check results the mailbox sensor reads per tick; its cursor
# takes the rest on the next tick.
RESOLVED_BATCH: Final = 100
# Days of a feed's identity values that the content check compares with.
IDENTITY_LOOKBACK_DAYS: Final = 90
# Hourly: Power BI refreshes the pick-slip tables twice a day and the
# inventory ones hourly, so a shorter interval reaches no report sooner.
SENSOR_INTERVAL_SECONDS: Final = 3600
MESSAGE_PAGE_SIZE: Final = 100
# The daemon abandons an evaluation after 60s and writes no cursor. A tick
# reads at most this many messages and resumes from the last one.
MAX_MESSAGES_PER_TICK: Final = 500
# A tick also stops paging after this long, so slow or throttled requests
# save a cursor before the daemon's limit.
LISTING_BUDGET_SECONDS: Final = 30
TICK_DURATION_WARNING_SECONDS: Final = 30
# Each listing starts this far before the newest message read, to catch
# late or skipped mail. A longer window re-reads too much mail per tick.
SENSOR_LOOKBACK: Final = datetime.timedelta(minutes=15)
SENSOR_EVALUATION_TIMEOUT_SECONDS: Final = 60

# --- Runs ----------------------------------------------------------------

# Exchange allows about 4 concurrent requests per app per mailbox.
# The deployment sets the limit of this pool to 4.
GRAPH_POOL: Final = "vendor_email_graph"
RUN_MAX_RETRIES: Final = "2"
# Safe because the steps hand over through S3, not local disk.
RUN_RETRY_STRATEGY: Final = "FROM_FAILURE"
# The run-retry daemon ignores `allow_retries=False` and uses this tag.
# Run retries then cover only run-level failures, such as a crashed worker.
RUN_RETRY_ON_STEP_FAILURE_TAG: Final = "dagster/retry_on_asset_or_op_failure"
RUN_RETRY_ON_STEP_FAILURE: Final = "false"
FETCH_RETRY_POLICY: Final = dagster.RetryPolicy(
    max_retries=3, delay=30, backoff=dagster.Backoff.EXPONENTIAL
)
# The load is one DELETE-and-COPY transaction, so a retry is safe.
# A content refusal sets allow_retries=False and skips these retries.
LOAD_RETRY_POLICY: Final = dagster.RetryPolicy(
    max_retries=2, delay=60, backoff=dagster.Backoff.EXPONENTIAL
)
REQUEST_TIMEOUT_SECONDS: Final = 60
# Graph's `size` is 340-684 bytes over the content (227 deliveries).
# A download shorter than `size` minus this margin was cut off.
DOWNLOAD_SIZE_SLACK_BYTES: Final = 8 * 1024
# The cleanup's delete is retried on throttling (429) and server errors
# (5xx), honouring `Retry-After`, up to this many requests in all.
DELETE_MAX_ATTEMPTS: Final = 5

# --- Archives ------------------------------------------------------------
# Counted on bytes written: a zip's headers are vendor input. Parsing
# takes several times a member's size in memory.
MAX_ARCHIVE_MEMBERS: Final = 50
MAX_MEMBER_BYTES: Final = 256 * 1024 * 1024
MAX_ARCHIVE_BYTES: Final = 512 * 1024 * 1024

# --- Checks --------------------------------------------------------------

# Above this share of unreadable cells, a column is lost, not mistyped.
# Then `cells_are_readable` is an ERROR, not a WARN.
UNREADABLE_ERROR_RATIO: Final = 0.01

# --- Quarantine ----------------------------------------------------------
QUARANTINE_ASSET_NAME: Final = "vendor_email_quarantine_raw_in_s3"
CONTENT_CHECK_ASSET_NAME: Final = "vendor_email_quarantine_content_check"
# The content check's metadata: the feed a held file fits, or empty.
RESOLVED_FEED_KEY: Final = "resolved_feed"
QUARANTINE_FEED_ID: Final = "quarantine"
# The mail must be in the mailbox to resolve a held file.
QUARANTINE_LOOKBACK_DAYS: Final = 14

# --- Cleanup -------------------------------------------------------------
CLEANUP_SCHEDULE_NAME: Final = "vendor_email_mailbox_cleanup_schedule"
CLEANUP_CRON: Final = "0 6 * * *"
CLEANUP_MIN_AGE_DAYS: Final = 14
CLEANUP_MIN_AGE_FLOOR_DAYS: Final = 7
# Live retention prevents mailbox quota exhaustion from blocking new mail.
CLEANUP_DRY_RUN: Final = False

# --- Run tags ------------------------------------------------------------
MESSAGE_TAG: Final = "vendor_email/graph_message_id"
INTERNET_MESSAGE_TAG: Final = "vendor_email/internet_message_id"
ATTACHMENT_TAG: Final = "vendor_email/attachment_id"
ATTACHMENT_NAME_TAG: Final = "vendor_email/attachment_name"
RECEIVED_AT_TAG: Final = "vendor_email/received_at"
SENDER_TAG: Final = "vendor_email/sender"
ALIAS_TAG: Final = "vendor_email/alias"
DELIVERY_KEY_TAG: Final = "vendor_email/delivery_key"
REASON_TAG: Final = "vendor_email/quarantine_reason"
CANDIDATES_TAG: Final = "vendor_email/candidate_feeds"
# On a quarantine run: the file may load into the one candidate it fits.
RESOLVABLE_TAG: Final = "vendor_email/resolvable"
# On a feed run that a quarantine run's content check requested.
RESOLVED_BY_TAG: Final = "vendor_email/resolved_by"
