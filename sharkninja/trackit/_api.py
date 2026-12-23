"""TrackIT API client for fetching the full active-shipments payload.

The ``allActiveShipments`` endpoint returns a single JSON array holding every
currently active shipment. The whole payload is returned as raw bytes so that
no field is dropped before it reaches Snowflake.
"""

import json
import logging
import time
from typing import Any

import requests

from sharkninja.trackit import _constants


def fetch_all_active_shipments(
    api_key: str,
    logger: logging.Logger,
) -> tuple[bytes, int]:
    """The raw allActiveShipments payload bytes and the number of shipment
    records they contain.

    The response body is returned unchanged (a byte-for-byte copy of what the
    API returned) alongside its validated record count, so callers may archive
    the exact bytes and know how many shipments they hold.

    Args:
        api_key: The TrackIT subscription key sent in the request header.
        logger: Logger instance for progress messages.

    Returns:
        A ``(raw_bytes, record_count)`` tuple.

    Raises:
        requests.HTTPError: If the API returns a non-retryable error status.
        requests.RequestException: If every attempt fails to reach the API.
        ValueError: If the payload is not a JSON array of objects.
    """
    response = _request_with_retries(api_key, logger)
    raw = response.content
    record_count = _validate_payload(raw)
    logger.info(
        "Downloaded %s active shipment records (%s bytes)",
        record_count,
        len(raw),
    )
    return raw, record_count


def _request_with_retries(
    api_key: str,
    logger: logging.Logger,
) -> requests.Response:
    """The successful GET response from the endpoint, obtained after retrying
    transient failures (connection errors and retryable status codes) with
    linear backoff.
    """
    headers = {_constants.API_KEY_HEADER: api_key}
    last_error: Exception | None = None

    for attempt in range(1, _constants.MAX_ATTEMPTS + 1):
        try:
            response = requests.get(
                _constants.ALL_ACTIVE_SHIPMENTS_URL,
                headers=headers,
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
            )
        except requests.RequestException as error:
            last_error = error
            logger.warning(
                "Request to TrackIT failed (attempt %s/%s): %s",
                attempt,
                _constants.MAX_ATTEMPTS,
                error,
            )
            _sleep_before_retry(attempt)
            continue

        if response.status_code in _constants.RETRYABLE_STATUS_CODES:
            last_error = requests.HTTPError(
                f"Retryable status {response.status_code}"
            )
            logger.warning(
                "TrackIT returned retryable status %s (attempt %s/%s)",
                response.status_code,
                attempt,
                _constants.MAX_ATTEMPTS,
            )
            _sleep_before_retry(attempt)
            continue

        response.raise_for_status()
        return response

    assert last_error is not None
    raise last_error


def _sleep_before_retry(attempt: int) -> None:
    """A linear-backoff pause before the next attempt; a no-op on the final
    attempt so the last failure surfaces immediately.
    """
    if attempt < _constants.MAX_ATTEMPTS:
        time.sleep(_constants.RETRY_BACKOFF_SECONDS * attempt)


def _validate_payload(raw: bytes) -> int:
    """The number of records in the payload, after confirming it is a JSON
    array whose elements are all objects.
    """
    try:
        payload: Any = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError(
            f"TrackIT payload is not valid JSON: {error}"
        ) from error

    if not isinstance(payload, list):
        raise ValueError(
            "TrackIT payload is not a JSON array; got "
            f"{type(payload).__name__}"
        )
    non_objects = sum(1 for record in payload if not isinstance(record, dict))
    if non_objects:
        raise ValueError(
            f"TrackIT payload contains {non_objects} non-object element(s); "
            "expected a JSON array of shipment objects."
        )
    return len(payload)
