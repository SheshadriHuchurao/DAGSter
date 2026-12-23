"""Constants for the TrackIT active-shipments API project."""

import datetime
from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("trackit")
GROUP_NAME: Final = str(DOMAIN)
SCHEMA_NAME: Final = "TRACKIT"

# Snowflake objects.
SHIPMENTS_TABLE: Final = f"{SCHEMA_NAME}.TRACKIT_SHIPMENTS"
SHIPMENTS_STAGING_TABLE: Final = f"{SCHEMA_NAME}.TRACKIT_SHIPMENTS_STAGING"
SHIPMENTS_STAGE: Final = f"{SCHEMA_NAME}.TRACKIT_SHIPMENTS_STAGE"

# S3 layout: a dated, gzipped raw archive. Every run is kept as its own
# immutable, timestamp-versioned file under a per-day partition, so intra-day
# reruns are all retained (no overwrite, no reliance on S3 bucket versioning).
# The external stage points at S3_PREFIX; each run's file is addressed relative
# to it as ``dt=YYYY-MM-DD/all_active_shipments_YYYYMMDDTHHMMSS.json.gz``.
S3_PREFIX: Final = "trackit/all_active_shipments"
OUTPUT_FILE_STEM: Final = "all_active_shipments"
OUTPUT_FILE_EXT: Final = "json.gz"

# API configuration.
API_BASE_URL: Final = "https://api.iqax.com/trackit-power-bi"
ALL_ACTIVE_SHIPMENTS_URL: Final = f"{API_BASE_URL}/allActiveShipments"
API_KEY_HEADER: Final = "Ocp-Apim-Subscription-Key"
API_KEY_ENV_VAR: Final = "TRACKIT_API_KEY"
REQUEST_TIMEOUT_SECONDS: Final = 300
MAX_ATTEMPTS: Final = 4
RETRY_BACKOFF_SECONDS: Final = 30
RETRYABLE_STATUS_CODES: Final = frozenset({429, 500, 502, 503, 504})

# Schedule (daily refresh at 04:00 America/New_York).
SCHEDULE_CRON: Final = "0 4 * * *"
TIMEZONE: Final = "America/New_York"


def partition_prefix(run_dt: datetime.datetime) -> str:
    """The S3 folder holding a single day's snapshots (Hive-style partition)."""
    return f"dt={run_dt.date().isoformat()}"


def _file_name(run_dt: datetime.datetime) -> str:
    """A run's timestamp-versioned gzip file name (unique per run, sortable).

    Microsecond precision (``%f``) is included so two runs started within the
    same second still get distinct keys and neither overwrites the other.
    """
    return (
        f"{OUTPUT_FILE_STEM}_"
        f"{run_dt.strftime('%Y%m%dT%H%M%S%f')}.{OUTPUT_FILE_EXT}"
    )


def s3_key(run_dt: datetime.datetime) -> str:
    """The full S3 key (relative to the bucket) for this run's gzipped payload."""
    return f"{S3_PREFIX}/{partition_prefix(run_dt)}/{_file_name(run_dt)}"


def stage_relative_path(run_dt: datetime.datetime) -> str:
    """This run's payload path relative to the external stage (``FILES`` value)."""
    return f"{partition_prefix(run_dt)}/{_file_name(run_dt)}"
