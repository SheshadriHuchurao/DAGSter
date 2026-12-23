"""HTTP client for the OpenAI Ads API."""

import datetime
import http
import json
import logging
from typing import Any, Optional, cast

import requests
from requests import adapters
from urllib3.util import retry

from . import _constants

# Enough of an error body to say what was rejected without flooding the logs.
_ERROR_BODY_MAX_CHARS = 1000


def build_session(api_key: str) -> requests.Session:
    """An authenticated HTTP session for one ad account.

    It retries connection errors and RETRYABLE_STATUS_CODES with backoff.
    """
    session = requests.Session()
    session.headers.update(
        {
            "Authorization": f"Bearer {api_key}",
            "Accept": "application/json",
            "User-Agent": _constants.USER_AGENT,
        }
    )
    retries = retry.Retry(
        total=_constants.MAX_RETRIES,
        backoff_factor=_constants.RETRY_BACKOFF_FACTOR_SECONDS,
        backoff_max=_constants.RETRY_BACKOFF_CAP_SECONDS,
        status_forcelist=_constants.RETRYABLE_STATUS_CODES,
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session.mount("https://", adapters.HTTPAdapter(max_retries=retries))
    return session


def fetch_ad_account(session: requests.Session) -> dict[str, Any]:
    """The ad account the session's API key is scoped to."""
    response = session.get(
        _constants.AD_ACCOUNT_ENDPOINT,
        timeout=_constants.REQUEST_TIMEOUT_SECONDS,
    )
    _raise_for_status(response)
    return cast(dict[str, Any], response.json())


def fetch_ad_insights(
    session: requests.Session,
    since: datetime.date,
    until: datetime.date,
    logger: logging.Logger,
) -> list[dict[str, Any]]:
    """Ad-level daily insight rows from since to until, inclusive.

    Dates are in the timezone of the ad account.
    """
    rows: list[dict[str, Any]] = []
    for range_since, range_until in _request_ranges(since, until):
        rows.extend(_fetch_range(session, range_since, range_until, logger))
    return rows


def _request_ranges(
    since: datetime.date, until: datetime.date
) -> list[tuple[datetime.date, datetime.date]]:
    """Consecutive inclusive ranges of at most MAX_REQUEST_DAYS days."""
    ranges = []
    start = since
    while start <= until:
        end = min(
            start + datetime.timedelta(days=_constants.MAX_REQUEST_DAYS - 1),
            until,
        )
        ranges.append((start, end))
        start = end + datetime.timedelta(days=1)
    return ranges


def _fetch_range(
    session: requests.Session,
    since: datetime.date,
    until: datetime.date,
    logger: logging.Logger,
) -> list[dict[str, Any]]:
    """Every page of one insights request, followed by its cursor."""
    params = _insights_params(since, until)
    rows: list[dict[str, Any]] = []
    cursor: Optional[str] = None
    seen_cursors: set[str] = set()
    while True:
        page_params = (
            params if cursor is None else [*params, ("after", cursor)]
        )
        response = session.get(
            _constants.AD_ACCOUNT_INSIGHTS_ENDPOINT,
            params=page_params,
            timeout=_constants.REQUEST_TIMEOUT_SECONDS,
        )
        _raise_for_status(response)
        page = response.json()
        rows.extend(page["data"])
        logger.info(
            "Fetched %d insight rows for %s to %s (%d so far)",
            len(page["data"]),
            since,
            until,
            len(rows),
        )
        if not page["has_more"]:
            return rows
        next_cursor = page.get("last_id")
        if not next_cursor or next_cursor in seen_cursors:
            raise RuntimeError(
                "OpenAI Ads insights reported more rows, but its page "
                "cursor did not advance to an unseen page"
            )
        seen_cursors.add(next_cursor)
        cursor = next_cursor


def _insights_params(
    since: datetime.date, until: datetime.date
) -> list[tuple[str, str]]:
    """Query parameters for one ad-level daily insights report."""
    time_range = json.dumps(
        {
            "type": "date_range",
            "since": since.isoformat(),
            "until": until.isoformat(),
        }
    )
    return [
        ("aggregation_level", _constants.AGGREGATION_LEVEL),
        ("time_granularity", _constants.TIME_GRANULARITY),
        ("time_ranges[]", time_range),
        ("attribution_window_days", str(_constants.ATTRIBUTION_WINDOW_DAYS)),
        (
            "view_through_attribution_window_days",
            str(_constants.VIEW_THROUGH_ATTRIBUTION_WINDOW_DAYS),
        ),
        ("attribution_time_basis", _constants.ATTRIBUTION_TIME_BASIS),
        ("includes[]", _constants.INCLUDE_ZERO_IMPRESSION_ITEMS),
        ("limit", str(_constants.PAGE_SIZE)),
        *(("fields[]", field) for field in _constants.INSIGHT_FIELDS),
    ]


def _raise_for_status(response: requests.Response) -> None:
    """Raises for an error status, keeping the API's error body.

    The body names the rejected input. raise_for_status alone drops it.
    """
    if response.status_code >= http.HTTPStatus.BAD_REQUEST:
        raise requests.HTTPError(
            f"{response.status_code} from {response.url}: "
            f"{response.text[:_ERROR_BODY_MAX_CHARS]}",
            response=response,
        )
