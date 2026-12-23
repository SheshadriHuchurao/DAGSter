"""In this module are engagement transcript Dagster assets."""

import csv
import io
import re
import time
from typing import Any, Final, Optional

import dagster_snowflake
import requests
import snowflake.connector as sf_connector
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils, utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_INCLUDED_FIELD_NAMES: Final = (
    _common.ENGAGEMENT_ID,
    "transcript_url",
    "transcript_content",
)

_ENGAGEMENT_TRANSCRIPTS: Final = _common.define_data_set(
    "engagement_transcripts"
)

# Rate limiting constants
_REQUEST_DELAY: Final = 1  # Delay between requests to avoid rate limiting

# Download transcript constants
_MAX_RETRIES: Final = 3
_WAIT_TIME: Final = 30
_TIME_LIMIT: Final = 300

# SQL query constants
_QUERY_WITH_EXCLUSION: Final = """
    SELECT
        e.engagement_id,
        e.transcript_url
    FROM ZOOM.engagements e
    LEFT JOIN ZOOM.engagement_transcripts et
        ON e.engagement_id = et.engagement_id
    WHERE e.transcript_url IS NOT NULL
        AND e.transcript_url != ''
        AND et.engagement_id IS NULL
        AND DATE(e.start_time) = TO_DATE(%s, 'YYYY-MM-DD')
    ORDER BY e.engagement_id
"""

_QUERY_NO_EXCLUSION: Final = """
    SELECT
        e.engagement_id,
        e.transcript_url
    FROM ZOOM.engagements e
    WHERE e.transcript_url IS NOT NULL
        AND e.transcript_url != ''
        AND DATE(e.start_time) = TO_DATE(%s, 'YYYY-MM-DD')
    ORDER BY e.engagement_id
"""

_QUERY_COUNT_TOTAL: Final = """
    SELECT COUNT(*)
    FROM ZOOM.engagements e
    WHERE DATE(e.start_time) = TO_DATE(%s, 'YYYY-MM-DD')
"""

_QUERY_COUNT_WITH_TRANSCRIPTS: Final = """
    SELECT COUNT(*)
    FROM ZOOM.engagements e
    WHERE e.transcript_url IS NOT NULL
        AND e.transcript_url != ''
        AND DATE(e.start_time) = TO_DATE(%s, 'YYYY-MM-DD')
"""

_QUERY_COUNT_PROCESSED: Final = """
    SELECT COUNT(*)
    FROM ZOOM.engagement_transcripts et
    INNER JOIN ZOOM.engagements e
        ON e.engagement_id = et.engagement_id
    WHERE DATE(e.start_time) = TO_DATE(%s, 'YYYY-MM-DD')
"""

_QUERY_TABLE_EXISTS: Final = """
    SELECT COUNT(*)
      FROM INFORMATION_SCHEMA.TABLES
      WHERE table_schema = 'ZOOM'
        AND table_name = 'ENGAGEMENT_TRANSCRIPTS'
"""


def _download_transcript(
    zoom_resource: _zoom_api.Resource,
    transcript_id: str,
    engagement_id: str,
) -> str:
    """Downloads transcript content with retry logic and token refresh.

    Args:
        zoom_resource: The Zoom API resource for authentication
        transcript_id: The transcript ID extracted from the transcript URL
        engagement_id: The engagement ID for logging purposes

    Returns:
        The transcript content as a string or "Not Available" if not found

    Raises:
        RuntimeError: If transcript download fails after all retries
    """
    endpoint = (
        f"/contact_center/engagements/transcripts/download/{transcript_id}"
    )

    logger = zoom_resource.logger
    session = requests.Session()

    retries = 0
    token_refreshed = False

    while True:
        # Get fresh headers (which may include refreshed token)
        session.headers.update(zoom_resource.headers)

        try:
            response = session.get(
                f"https://api.zoom.us/v2{endpoint}",
                timeout=_TIME_LIMIT,
            )

            logger.debug(
                f"API response for engagement {engagement_id}: "
                f"HTTP {response.status_code}"
            )

            if response.status_code == 200:
                logger.info(
                    f"Successfully downloaded transcript for engagement "
                    f"{engagement_id} (length: {len(response.text)} chars)"
                )
                return response.text

            if response.status_code == 404:
                logger.warning(
                    f"Transcript not found for engagement {engagement_id} "
                    "(404 - transcript no longer available). Using 'Not Available' as content."
                )
                return "Not Available"

            if response.status_code == 401 and not token_refreshed:
                # Token expired, force refresh and retry once
                logger.warning(
                    f"Token expired for engagement {engagement_id}. "
                    "Forcing token refresh and retrying."
                )
                # Force token regeneration using the public method
                zoom_resource.refresh_token()
                token_refreshed = True
                continue  # Retry immediately with new token

            # For other HTTP errors, use retry logic
            logger.warning("API response not ok")
            logger.warning(response.text)
            if retries < _MAX_RETRIES:
                logger.info("Waiting and then retrying")
                time.sleep(_WAIT_TIME)
                retries += 1
                # Reset token refresh flag for next retry cycle
                token_refreshed = False
            else:
                error_msg = (
                    f"Failed to download transcript for engagement {engagement_id} "
                    f"after {_MAX_RETRIES} retries: HTTP {response.status_code}: {response.text}"
                )
                logger.error(error_msg)
                raise RuntimeError(error_msg)

        except requests.RequestException as e:
            if retries < _MAX_RETRIES:
                logger.warning(
                    f"Request exception for engagement {engagement_id}: {e}. "
                    f"Retrying in {_WAIT_TIME} seconds"
                )
                time.sleep(_WAIT_TIME)
                retries += 1
                # Reset token refresh flag for next retry cycle
                token_refreshed = False
            else:
                error_msg = (
                    f"Request exception after {_MAX_RETRIES} retries "
                    f"for engagement {engagement_id}: {e}"
                )
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e


# Helper functions to keep assets concise and readable


def _refresh_zoom_token_if_expired(
    zoom_resource: _zoom_api.Resource,
    response: requests.Response,
    engagement_id: str,
) -> bool:
    """Check if token expired and refresh if needed.

    Args:
        zoom_resource: The Zoom API resource
        response: The HTTP response to check
        engagement_id: For logging purposes

    Returns:
        True if token was refreshed, False otherwise
    """
    if response.status_code == 401:
        zoom_resource.logger.warning(
            f"Token expired for engagement {engagement_id}. "
            "Forcing token refresh."
        )
        # Force token regeneration using the public method
        zoom_resource.refresh_token()
        return True
    return False


def _execute_count(
    cursor: sf_connector.cursor.SnowflakeCursor,
    query: str,
    params: Optional[tuple[Any, ...]] = None,
) -> int:
    """Execute a COUNT(*) query and return an int, safely handling None rows."""
    if params is None:
        cursor.execute(query)
    else:
        cursor.execute(query, params)
    result = cursor.fetchone()
    return int(result[0]) if result else 0


def _table_exists(cursor: sf_connector.cursor.SnowflakeCursor) -> bool:
    """Returns `True` if the transcript table exists."""
    cursor.execute(_QUERY_TABLE_EXISTS)
    result = cursor.fetchone()
    return bool(result is not None and result[0] > 0)


def _fetch_engagement_rows(
    cursor: sf_connector.cursor.SnowflakeCursor,
    query: str,
    partition_date: str,
) -> list[tuple[str, str]]:
    """Fetch engagement_id and transcript_url rows for a given date."""
    cursor.execute(query, (partition_date,))
    rows = cursor.fetchall()
    return [(str(eid), str(url)) for (eid, url) in rows]


def _rows_to_engagement_dicts(
    rows: list[tuple[str, str]],
) -> list[dict[str, str]]:
    """Convert (engagement_id, transcript_url) rows to dicts."""
    return [
        {
            _common.ENGAGEMENT_ID: engagement_id,
            "transcript_url": transcript_url,
        }
        for engagement_id, transcript_url in rows
    ]


def _is_valid_url(url: str) -> bool:
    """Basic validation for transcript URLs."""
    cleaned = url.strip()
    return bool(cleaned and cleaned.startswith("http"))


def _filter_transcript_urls(
    context: dagster.AssetExecutionContext,
    batches_for_transcripts: list[dict[str, Any]],
) -> tuple[list[dict[str, str]], dict[str, int]]:
    """Validate and normalize transcript urls and collect stats."""
    transcript_data: list[dict[str, str]] = []
    stats = {
        "invalid": 0,
        "missing_url": 0,
        "missing_id": 0,
    }

    for i, engagement_data in enumerate(batches_for_transcripts):
        transcript_url = engagement_data.get("transcript_url")
        engagement_id = engagement_data.get(_common.ENGAGEMENT_ID)

        if i < 5:
            context.log.debug(
                f"Processing engagement {engagement_id} with URL: {transcript_url}"
            )

        if not engagement_id:
            stats["missing_id"] += 1
            context.log.debug(
                f"Skipping engagement data with missing ID: {engagement_data}"
            )
            continue

        if not transcript_url:
            stats["missing_url"] += 1
            context.log.debug(
                f"Skipping engagement {engagement_id} with missing transcript_url"
            )
            continue

        if not _is_valid_url(transcript_url):
            stats["invalid"] += 1
            context.log.debug(
                f"Skipping engagement {engagement_id} with invalid URL: '{transcript_url}'"
            )
            continue

        transcript_data.append(
            {
                _common.ENGAGEMENT_ID: str(engagement_id),
                "transcript_url": transcript_url.strip(),
            }
        )

    return transcript_data, stats


def _extract_transcript_id(transcript_url: str) -> str:
    """Extract the transcript id from a Zoom transcript download URL."""
    match = re.search(r"/transcripts/download/([^/?]+)", transcript_url)
    if not match:
        raise ValueError(f"Invalid transcript URL format: {transcript_url}")
    return match.group(1)


def _process_engagement(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    url_data: dict[str, str],
) -> dict[str, Any]:
    """Process a single engagement: extract id, download transcript, build record."""
    engagement_id = url_data[_common.ENGAGEMENT_ID]
    transcript_url = url_data["transcript_url"]

    context.log.debug(f"Transcript URL: {transcript_url}")

    try:
        transcript_id = _extract_transcript_id(transcript_url)
    except ValueError as exc:
        # Re-raise as RuntimeError for consistency with pipeline errors
        error_msg = (
            f"Invalid transcript URL format for engagement {engagement_id}: "
            f"{transcript_url}"
        )
        context.log.error(error_msg)
        raise RuntimeError(error_msg) from exc

    context.log.debug(
        f"Extracted transcript ID: {transcript_id} for engagement {engagement_id}"
    )

    transcript_content = _download_transcript(
        zoom_resource,
        transcript_id,
        engagement_id,
    )

    return {
        _common.ENGAGEMENT_ID: engagement_id,
        "transcript_url": transcript_url,
        "transcript_content": transcript_content,
    }


def _rate_limit_sleep(
    context: dagster.AssetExecutionContext, i: int, total: int
) -> None:
    """Sleep between requests to respect rate limits, skipping the final item."""
    if i < total - 1:
        context.log.debug(
            f"Waiting {_REQUEST_DELAY} seconds before next request"
        )
        time.sleep(_REQUEST_DELAY)


# To be used in another asset, assets must share names with function
# parameters.


def _log_engagement_stats(
    context: dagster.AssetExecutionContext,
    cursor: sf_connector.cursor.SnowflakeCursor,
    partition_date: str,
) -> None:
    """Log debug statistics about engagements for the partition."""
    total_engagements = _execute_count(
        cursor, _QUERY_COUNT_TOTAL, (partition_date,)
    )
    context.log.debug(
        f"Total engagements for {partition_date}: {total_engagements}"
    )

    engagements_with_transcripts = _execute_count(
        cursor, _QUERY_COUNT_WITH_TRANSCRIPTS, (partition_date,)
    )
    context.log.debug(
        "Engagements with transcript URLs for "
        f"{partition_date}: {engagements_with_transcripts}"
    )


def _get_processed_count_and_log(
    context: dagster.AssetExecutionContext,
    cursor: sf_connector.cursor.SnowflakeCursor,
    partition_date: str,
) -> None:
    """Get and log count of already processed engagements."""
    already_processed = _execute_count(
        cursor, _QUERY_COUNT_PROCESSED, (partition_date,)
    )
    context.log.info(
        "Engagements already processed for "
        f"{partition_date}: {already_processed}"
    )


def _fetch_and_convert_engagement_data(
    context: dagster.AssetExecutionContext,
    cursor: sf_connector.cursor.SnowflakeCursor,
    partition_date: str,
) -> list[dict[str, Any]]:
    """Fetch engagement data and convert to appropriate format."""
    table_exists = _table_exists(cursor)

    if table_exists:
        context.log.info(
            "engagement_transcripts table exists, using exclusion query"
        )
        raw_results = _fetch_engagement_rows(
            cursor, _QUERY_WITH_EXCLUSION, partition_date
        )
        _get_processed_count_and_log(context, cursor, partition_date)
    else:
        context.log.info(
            "engagement_transcripts table does not exist, processing all engagements"
        )
        raw_results = _fetch_engagement_rows(
            cursor, _QUERY_NO_EXCLUSION, partition_date
        )

    context.log.info(f"Raw query returned {len(raw_results)} rows")
    return _rows_to_engagement_dicts(raw_results)


def _log_sample_engagement_data(
    context: dagster.AssetExecutionContext,
    raw_results: list[tuple[str, str]],
) -> None:
    """Log a sample of engagement data for debugging."""
    for _, row in enumerate(raw_results[:5]):
        engagement_id, transcript_url = row
        context.log.debug(
            f"Engagement ID {engagement_id} with transcript URL: {transcript_url[:100]}..."
        )

    if len(raw_results) > 5:
        context.log.debug(
            f"... and {len(raw_results) - 5} more engagement IDs"
        )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def engagement_batches_for_transcripts(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> list[dict[str, Any]]:
    """Engagements from database with transcript URLs that haven't been processed yet."""

    partition_date = context.partition_key
    context.log.info(
        f"Processing engagement transcripts for partition: {partition_date}"
    )

    with snowflake.get_connection() as connection:
        cursor = connection.cursor()
        try:
            _log_engagement_stats(context, cursor, partition_date)
            engagement_data = _fetch_and_convert_engagement_data(
                context, cursor, partition_date
            )

            # Convert back to raw_results for logging sample data
            raw_results = [
                (data[_common.ENGAGEMENT_ID], data["transcript_url"])
                for data in engagement_data
            ]
            _log_sample_engagement_data(context, raw_results)

            context.log.info(
                f"Found {len(engagement_data)} engagements with "
                f"unprocessed transcripts for {partition_date}"
            )

            if len(engagement_data) == 0:
                # Get counts for warning message
                total_count = _execute_count(
                    cursor, _QUERY_COUNT_TOTAL, (partition_date,)
                )
                transcript_count = _execute_count(
                    cursor, _QUERY_COUNT_WITH_TRANSCRIPTS, (partition_date,)
                )
                context.log.warning(
                    f"No unprocessed engagements found for {partition_date}. "
                    f"Total engagements: {total_count}, "
                    f"With transcripts: {transcript_count}"
                )

            return engagement_data

        finally:
            cursor.close()


def _log_validation_summary(
    context: dagster.AssetExecutionContext,
    transcript_data: list[dict[str, str]],
    stats: dict[str, int],
) -> None:
    """Log validation results and engagement IDs."""
    context.log.info(
        f"Validation results - Valid URLs: {len(transcript_data)}, "
        f"Invalid URLs: {stats['invalid']}, Missing URLs: {stats['missing_url']}, "
        f"Missing IDs: {stats['missing_id']}"
    )

    if len(transcript_data) > 0:
        engagement_ids = [
            data[_common.ENGAGEMENT_ID] for data in transcript_data
        ]
        context.log.info(
            f"Valid engagement IDs: {engagement_ids[:10]}"
            f"{'...' if len(engagement_ids) > 10 else ''}"
        )


@dagster.asset(
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    ins={
        "batches_data": dagster.AssetIn("engagement_batches_for_transcripts")
    },
)
def engagement_transcript_urls(
    context: dagster.AssetExecutionContext,
    batches_data: list[dict[str, Any]],
) -> list[dict[str, str]]:
    """Engagement IDs and transcript URLs for engagements that have transcript URLs."""

    context.log.info(f"Processing {len(batches_data)} engagement batches")

    transcript_data, stats = _filter_transcript_urls(context, batches_data)

    _log_validation_summary(context, transcript_data, stats)
    return transcript_data


def _log_processing_start(
    context: dagster.AssetExecutionContext,
    transcript_urls: list[dict[str, str]],
) -> None:
    """Log processing start information."""
    context.log.info(
        f"Starting transcript download for {len(transcript_urls)} engagements"
    )
    context.log.info(
        "Processing engagements sequentially with rate limit handling"
    )

    if len(transcript_urls) > 0:
        engagement_ids = [
            url_data[_common.ENGAGEMENT_ID] for url_data in transcript_urls
        ]
        context.log.info(
            f"Engagement IDs to process: {engagement_ids[:10]}"
            f"{'...' if len(engagement_ids) > 10 else ''}"
        )


def _process_transcripts_to_csv(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    transcript_urls: list[dict[str, str]],
) -> tuple[io.StringIO, int]:
    """Process all transcripts and write directly to CSV."""
    text_stream = io.StringIO()
    writer = csv.DictWriter(text_stream, _INCLUDED_FIELD_NAMES)
    writer.writeheader()

    total = len(transcript_urls)
    processed_count = 0

    for i, url_data in enumerate(transcript_urls):
        engagement_id = url_data[_common.ENGAGEMENT_ID]
        context.log.debug(
            f"Processing engagement {engagement_id} ({i+1}/{total})"
        )

        transcript_record = _process_engagement(
            context=context,
            zoom_resource=zoom_resource,
            url_data=url_data,
        )

        writer.writerow(transcript_record)
        processed_count += 1

        _rate_limit_sleep(context, i, total)

        if (i + 1) % 10 == 0:
            context.log.info(
                f"Processed {i + 1}/{total} engagements successfully"
            )

    return text_stream, processed_count


@dagster.asset(
    compute_kind=_common.ZOOM_API,
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    ins={"transcript_urls": dagster.AssetIn("engagement_transcript_urls")},
)
def engagement_transcripts_csv(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    transcript_urls: list[dict[str, str]],
) -> io.BytesIO:
    """Engagement transcripts downloaded and converted directly to compressed CSV format."""

    _log_processing_start(context, transcript_urls)

    text_stream, processed_count = _process_transcripts_to_csv(
        context, zoom_resource, transcript_urls
    )

    context.log.info(f"Successfully downloaded {processed_count} transcripts")

    # Convert to compressed byte stream
    csv_data = utils.convert_to_byte_stream(text_stream)

    context.log.info(
        f"CSV conversion complete. CSV size: {len(csv_data.getvalue())} bytes"
    )
    return csv_data


@dagster.asset(
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    ins={"csv_data": dagster.AssetIn("engagement_transcripts_csv")},
)
def engagement_transcripts_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    csv_data: io.BytesIO,
) -> None:
    """Engagement transcripts in a compressed CSV format in an S3 bucket."""
    context.log.info(
        f"Uploading engagement transcripts to S3 for partition: {context.partition_key}"
    )
    context.log.info(f"CSV data size: {len(csv_data.getvalue())} bytes")

    partition_utils.upload_to_s3(
        context.partition_key,
        s3_resource,
        _ENGAGEMENT_TRANSCRIPTS,
        csv_data,
    )

    context.log.info("Successfully uploaded engagement transcripts to S3")


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[engagement_transcripts_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def engagement_transcripts_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Engagement transcripts in a Snowflake table."""
    context.log.info(
        f"Merging engagement transcripts into Snowflake table for "
        f"partition: {context.partition_key}"
    )

    _common.merge(context, s3_resource, snowflake, _ENGAGEMENT_TRANSCRIPTS)

    context.log.info(
        "Successfully merged engagement transcripts into Snowflake table"
    )
