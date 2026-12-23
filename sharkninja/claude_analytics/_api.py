"""HTTP clients for the Claude Enterprise Analytics API and the Anthropic Admin API."""

import json
import logging
import pathlib
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import requests

from . import _constants


def _one_day_window(date: str) -> tuple[str, str]:
    """Returns (starting_at, ending_at) ISO-8601 UTC strings spanning one day."""
    start_dt = datetime.strptime(date, _constants.DATE_FORMAT).replace(
        tzinfo=timezone.utc
    )
    end_dt = start_dt + timedelta(days=1)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    return start_dt.strftime(fmt), end_dt.strftime(fmt)


def _write_page_json(
    file_path: pathlib.Path,
    rows: list[dict[str, Any]],
    total_so_far: int,
    logger: logging.Logger,
) -> None:
    """Writes one page of rows to a JSON file."""
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2)
    logger.info(
        "Saved %s with %d result rows (total so far: %d)",
        file_path.name,
        len(rows),
        total_so_far,
    )


def _fetch_usage_report_page(
    headers: dict[str, str],
    starting_at: str,
    ending_at: str,
    page_token: Optional[str],
    logger: logging.Logger,
) -> tuple[list[dict[str, Any]], Optional[str]]:
    """Fetches one page of the usage report. Returns (rows, next_page)."""
    params: dict[str, str | int | list[str]] = {
        "starting_at": starting_at,
        "ending_at": ending_at,
        "group_by[]": [
            "product",
            "model",
            "context_window",
            "inference_geo",
        ],
    }
    if page_token:
        params["page"] = page_token

    response = _request_with_retries(
        _constants.USAGE_REPORT_ENDPOINT, headers, params, logger
    )
    if response.status_code >= 400:
        logger.error(
            "Usage report request failed: status=%d, url=%s, body=%s",
            response.status_code,
            response.url,
            response.text,
        )
    response.raise_for_status()
    data = response.json()
    buckets = data.get("data", [])
    rows = [r for bucket in buckets for r in bucket.get("results", [])]
    return rows, data.get("next_page")


@dataclass(frozen=True)
class PaginatedFetchConfig:
    """Configuration for fetching a paginated analytics endpoint."""

    api_key: str
    endpoint_url: str
    date: str
    file_prefix: str


def fetch_paginated_endpoint(
    config: PaginatedFetchConfig,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches all pages from a paginated analytics endpoint for a date.

    Args:
        config: API endpoint configuration.
        logger: Logger instance for progress messages.
        output_dir: Directory to write JSON page files into.

    Returns:
        The output directory containing the downloaded JSON files.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    for existing in output_dir.glob("*.json"):
        existing.unlink()

    page_token: Optional[str] = None
    page_count = 0
    total_items = 0

    while True:
        data = _fetch_page(
            config.api_key,
            config.endpoint_url,
            config.date,
            page_token,
            logger,
        )

        results = data.get("data", [])
        next_page = data.get("next_page")

        page_count += 1
        total_items += len(results)

        file_path = output_dir / f"{config.file_prefix}_page_{page_count}.json"
        with open(file_path, "w", encoding="utf-8") as json_file:
            json.dump(results, json_file, indent=2)
        logger.info(
            "Saved %s with %d records (total so far: %d)",
            file_path.name,
            len(results),
            total_items,
        )

        if not next_page or not results:
            break

        page_token = next_page
        time.sleep(0.2)

    logger.info(
        "Download completed: %d pages, %d total records",
        page_count,
        total_items,
    )
    return output_dir


def fetch_user_activity(
    api_key: str,
    date: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches all pages of user activity for a date."""
    config = PaginatedFetchConfig(
        api_key=api_key,
        endpoint_url=_constants.USERS_ENDPOINT,
        date=date,
        file_prefix="user_activity",
    )
    return fetch_paginated_endpoint(
        config=config,
        logger=logger,
        output_dir=output_dir,
    )


def fetch_activity_summary(
    api_key: str,
    date: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches the activity summary for a single date.

    Uses starting_date=date with no ending_date to get one day of summary.

    Args:
        api_key: Claude Enterprise Analytics API key.
        date: Date to fetch in YYYY-MM-DD format.
        logger: Logger instance for progress messages.
        output_dir: Directory to write the JSON file into.

    Returns:
        The output directory containing the downloaded JSON file.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    for existing in output_dir.glob("*.json"):
        existing.unlink()

    headers = {"x-api-key": api_key}
    params: dict[str, str | int] = {"starting_date": date}

    logger.info("Fetching activity summary for date=%s", date)
    response = _request_with_retries(
        _constants.SUMMARIES_ENDPOINT, headers, params, logger
    )
    response.raise_for_status()
    data = response.json()

    file_path = output_dir / "activity_summary.json"
    with open(file_path, "w", encoding="utf-8") as json_file:
        json.dump(data.get("data", [data]), json_file, indent=2)
    logger.info("Saved activity summary to %s", file_path.name)

    return output_dir


def fetch_chat_project_usage(
    api_key: str,
    date: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches all pages of chat project usage for a date."""
    config = PaginatedFetchConfig(
        api_key=api_key,
        endpoint_url=_constants.PROJECTS_ENDPOINT,
        date=date,
        file_prefix="chat_project_usage",
    )
    return fetch_paginated_endpoint(
        config=config,
        logger=logger,
        output_dir=output_dir,
    )


def fetch_skill_usage(
    api_key: str,
    date: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches all pages of skill usage for a date."""
    config = PaginatedFetchConfig(
        api_key=api_key,
        endpoint_url=_constants.SKILLS_ENDPOINT,
        date=date,
        file_prefix="skill_usage",
    )
    return fetch_paginated_endpoint(
        config=config,
        logger=logger,
        output_dir=output_dir,
    )


@dataclass(frozen=True)
class TimeBucketedReportConfig:
    """Configuration for fetching a time-bucketed report endpoint."""

    fetch_page_fn: Any
    headers: dict[str, str]
    date: str
    file_prefix: str


def _fetch_time_bucketed_report(
    config: TimeBucketedReportConfig,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Shared pagination loop for time-bucketed report endpoints.

    Both the usage_report and cost_report APIs return responses shaped as::

        {"data": [{"starting_at": ..., "ending_at": ..., "results": [...]}],
         "has_more": bool, "next_page": "..."}

    This is structurally different from the analytics endpoints (which return a
    flat ``data`` list), so ``fetch_paginated_endpoint`` cannot be reused here.
    This helper owns the while-loop, file writing, and logging so individual
    report functions only need to supply their endpoint-specific page fetcher.

    Args:
        config: Report endpoint configuration. ``fetch_page_fn`` is a callable
            ``(headers, starting_at, ending_at, page_token, logger) ->
            (rows, next_page)``.
        logger: Logger instance.
        output_dir: Directory for downloaded JSON files.

    Returns:
        The output directory containing the downloaded JSON page files.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    for existing in output_dir.glob("*.json"):
        existing.unlink()

    starting_at, ending_at = _one_day_window(config.date)
    page_token: Optional[str] = None
    page_count = 0
    total_results = 0

    while True:
        logger.info(
            "Fetching %s: date=%s, page=%s",
            config.file_prefix,
            config.date,
            page_token or "first",
        )
        results, next_page = config.fetch_page_fn(
            config.headers, starting_at, ending_at, page_token, logger
        )

        page_count += 1
        total_results += len(results)
        file_path = output_dir / f"{config.file_prefix}_page_{page_count}.json"
        _write_page_json(file_path, results, total_results, logger)

        if not next_page:
            break

        page_token = next_page
        time.sleep(0.2)

    logger.info(
        "%s download completed: %d pages, %d total rows",
        config.file_prefix,
        page_count,
        total_results,
    )
    return output_dir


def fetch_usage_report(
    api_key: str,
    date: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches the token usage report for a single date."""
    headers = {"x-api-key": api_key}
    return _fetch_time_bucketed_report(
        config=TimeBucketedReportConfig(
            fetch_page_fn=_fetch_usage_report_page,
            headers=headers,
            date=date,
            file_prefix="usage_report",
        ),
        logger=logger,
        output_dir=output_dir,
    )


def _make_bucketed_admin_api_page_fn(
    endpoint: str, group_by: list[str], error_label: str
) -> Any:
    """Returns a page-fetcher for an Admin API time-bucketed endpoint.

    The returned function matches the (headers, starting_at, ending_at,
    page_token, logger) signature expected by TimeBucketedReportConfig.
    Both cost_report and messages_usage_report share the inner logic; they
    differ only in endpoint URL and group_by dimensions.
    ``next_page`` is only returned when ``has_more`` is true.
    """

    def _page_fn(
        headers: dict[str, str],
        starting_at: str,
        ending_at: str,
        page_token: Optional[str],
        logger: logging.Logger,
    ) -> tuple[list[dict[str, Any]], Optional[str]]:
        params: dict[str, str | int | list[str]] = {
            "starting_at": starting_at,
            "ending_at": ending_at,
            "bucket_width": "1d",
            "group_by[]": group_by,
        }
        if page_token:
            params["page"] = page_token
        response = _request_with_retries(endpoint, headers, params, logger)
        if response.status_code >= 400:
            logger.error(
                "%s request failed: status=%d, url=%s, body=%s",
                error_label,
                response.status_code,
                response.url,
                response.text,
            )
        response.raise_for_status()
        data = response.json()
        buckets = data.get("data", [])
        rows = [r for bucket in buckets for r in bucket.get("results", [])]
        next_page = data.get("next_page") if data.get("has_more") else None
        return rows, next_page

    return _page_fn


_fetch_cost_report_page = _make_bucketed_admin_api_page_fn(
    _constants.COST_REPORT_ENDPOINT,
    ["workspace_id", "description"],
    "Cost report",
)


def fetch_cost_report(
    api_key: str,
    date: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches the USD cost report for a single date.

    Unlike the analytics endpoints, requires the org Admin key
    (``sk-ant-admin...``) and the ``anthropic-version`` header.
    """
    headers = {
        "x-api-key": api_key,
        "anthropic-version": _constants.ANTHROPIC_VERSION,
    }
    return _fetch_time_bucketed_report(
        config=TimeBucketedReportConfig(
            fetch_page_fn=_fetch_cost_report_page,
            headers=headers,
            date=date,
            file_prefix="cost_report",
        ),
        logger=logger,
        output_dir=output_dir,
    )


_fetch_messages_usage_report_page = _make_bucketed_admin_api_page_fn(
    _constants.MESSAGES_USAGE_REPORT_ENDPOINT,
    ["account_id", "api_key_id", "service_account_id", "model"],
    "Messages usage report",
)


def fetch_messages_usage_report(
    api_key: str,
    date: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches per-user token usage for a single date from the Admin API.

    Groups by account_id, api_key_id, service_account_id, and model so each
    row identifies which identity (user or API key) consumed which model's
    tokens. Requires the org Admin key.
    """
    headers = {
        "x-api-key": api_key,
        "anthropic-version": _constants.ANTHROPIC_VERSION,
    }
    return _fetch_time_bucketed_report(
        config=TimeBucketedReportConfig(
            fetch_page_fn=_fetch_messages_usage_report_page,
            headers=headers,
            date=date,
            file_prefix="messages_usage_report",
        ),
        logger=logger,
        output_dir=output_dir,
    )


def fetch_workspace_keys(
    api_key: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches all workspace keys for the org — a daily snapshot for key-name attribution.

    Pagination uses ``after_id`` / ``last_id`` cursors. The endpoint returns
    the current key list with no date parameter. Requires the org Admin key.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    for existing in output_dir.glob("*.json"):
        existing.unlink()

    headers = {
        "x-api-key": api_key,
        "anthropic-version": _constants.ANTHROPIC_VERSION,
    }
    after_id: Optional[str] = None
    page_count = 0
    total_results = 0

    while True:
        params: dict[str, str | int] = {"limit": 100}
        if after_id:
            params["after_id"] = after_id

        logger.info(
            "Fetching workspace_keys: page=%s, after_id=%s",
            page_count + 1,
            after_id or "first",
        )
        response = _request_with_retries(
            _constants.WORKSPACE_KEYS_ENDPOINT, headers, params, logger
        )
        if response.status_code >= 400:
            logger.error(
                "Workspace keys request failed: status=%d, url=%s, body=%s",
                response.status_code,
                response.url,
                response.text,
            )
        response.raise_for_status()
        data = response.json()

        rows = data.get("data", [])
        has_more = data.get("has_more", False)
        last_id = data.get("last_id")

        page_count += 1
        total_results += len(rows)
        file_path = output_dir / f"workspace_keys_page_{page_count}.json"
        _write_page_json(file_path, rows, total_results, logger)

        if not has_more or not last_id:
            break

        after_id = last_id
        time.sleep(0.2)

    logger.info(
        "workspace_keys download completed: %d pages, %d total keys",
        page_count,
        total_results,
    )
    return output_dir


def _fetch_activity_feed_page(
    headers: dict[str, str],
    starting_at: str,
    ending_at: str,
    after_id: Optional[str],
    logger: logging.Logger,
) -> tuple[list[dict[str, Any]], bool, Optional[str]]:
    """Fetches one page of the Activity Feed. Returns (rows, has_more, last_id)."""
    params: dict[str, str | int] = {
        "created_at.gte": starting_at,
        "created_at.lt": ending_at,
        "limit": _constants.ACTIVITY_FEED_PAGE_SIZE,
    }
    if after_id:
        params["after_id"] = after_id

    response = _request_with_retries(
        _constants.ACTIVITIES_ENDPOINT, headers, params, logger
    )
    if response.status_code >= 400:
        logger.error(
            "Activity feed request failed: status=%d, url=%s, body=%s",
            response.status_code,
            response.url,
            response.text,
        )
    response.raise_for_status()
    data = response.json()
    return (
        data.get("data", []),
        data.get("has_more", False),
        data.get("last_id"),
    )


def fetch_activity_feed(
    api_key: str,
    date: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches the Compliance Activity Feed for a single UTC day.

    The feed is the per-event source from which user dormancy is derived: each
    activity carries a ``created_at`` timestamp and an ``actor`` (with
    ``user_id`` / ``email_address`` for ``user_actor`` events). Taking
    ``MAX(created_at)`` per actor downstream yields each user's last-seen time.

    Pages the cursor (``after_id`` -> next response's ``last_id``) within a
    one-day ``created_at`` window. The feed is newest-first; advancing the
    cursor walks toward older entries within the window until ``has_more`` is
    false. Requires a key carrying the ``read:compliance_activities`` scope —
    the org Admin key reaches the Activity Feed. Documented compliance examples
    send ``x-api-key`` only (no ``anthropic-version`` header).
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    for existing in output_dir.glob("*.json"):
        existing.unlink()

    headers = {"x-api-key": api_key}
    starting_at, ending_at = _one_day_window(date)
    after_id: Optional[str] = None
    page_count = 0
    total_results = 0

    while True:
        logger.info(
            "Fetching activity_feed: date=%s, page=%s, after_id=%s",
            date,
            page_count + 1,
            after_id or "first",
        )
        rows, has_more, last_id = _fetch_activity_feed_page(
            headers, starting_at, ending_at, after_id, logger
        )

        page_count += 1
        total_results += len(rows)
        file_path = output_dir / f"activity_feed_page_{page_count}.json"
        _write_page_json(file_path, rows, total_results, logger)

        if not has_more:
            break
        if not last_id:
            # has_more=true but no cursor to advance with — advancing is
            # impossible, so stop. Warn loudly: the day may be incomplete
            # rather than fully captured.
            logger.warning(
                "activity_feed: has_more=true but last_id missing after page "
                "%d (date=%s) — stopping; the day may be incompletely "
                "captured.",
                page_count,
                date,
            )
            break
        if last_id == after_id:
            # Cursor returned the same value it was given — the page did not
            # advance. Stop instead of re-requesting the same page forever.
            logger.warning(
                "activity_feed: cursor did not advance (last_id=%s repeated) "
                "after page %d (date=%s) — stopping to avoid an infinite loop.",
                last_id,
                page_count,
                date,
            )
            break

        after_id = last_id
        time.sleep(0.2)

    logger.info(
        "activity_feed download completed: %d pages, %d total activities",
        page_count,
        total_results,
    )
    return output_dir


def fetch_connector_usage(
    api_key: str,
    date: str,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches all pages of connector usage for a date."""
    config = PaginatedFetchConfig(
        api_key=api_key,
        endpoint_url=_constants.CONNECTORS_ENDPOINT,
        date=date,
        file_prefix="connector_usage",
    )
    return fetch_paginated_endpoint(
        config=config,
        logger=logger,
        output_dir=output_dir,
    )


_MAX_RETRIES: int = 3
_DEFAULT_RETRY_WAIT: dict[int, int] = {429: 60, 503: 30}


def _request_with_retries(
    url: str,
    headers: dict[str, str],
    params: Mapping[str, str | int | list[str]],
    logger: logging.Logger,
) -> requests.Response:
    """Makes a GET request with bounded retry logic.

    Retries up to _MAX_RETRIES times on 429/503 responses and network
    exceptions, honouring the Retry-After response header when present.
    """
    last_network_exc: Optional[Exception] = None
    response: Optional[requests.Response] = None

    for attempt in range(1, _MAX_RETRIES + 1):
        try:
            response = requests.get(
                url, headers=headers, params=params, timeout=60
            )
        except requests.exceptions.RequestException as exc:
            last_network_exc = exc
            wait = 30 * attempt
            logger.warning(
                "Network error on attempt %d/%d: %s. Retrying in %d seconds.",
                attempt,
                _MAX_RETRIES,
                exc,
                wait,
            )
            if attempt < _MAX_RETRIES:
                time.sleep(wait)
            continue

        last_network_exc = None
        if response.status_code not in _DEFAULT_RETRY_WAIT:
            return response

        if attempt == _MAX_RETRIES:
            return response

        default_wait = _DEFAULT_RETRY_WAIT[response.status_code]
        retry_after = response.headers.get("Retry-After", "")
        wait = int(retry_after) if retry_after.isdigit() else default_wait
        logger.warning(
            "HTTP %d on attempt %d/%d. Retrying in %d seconds.",
            response.status_code,
            attempt,
            _MAX_RETRIES,
            wait,
        )
        time.sleep(wait)

    if last_network_exc is not None:
        raise last_network_exc
    assert response is not None
    return response


def _fetch_page(
    api_key: str,
    endpoint_url: str,
    date: str,
    page_token: Optional[str],
    logger: logging.Logger,
) -> dict[str, Any]:
    """Fetches a single page from a paginated analytics endpoint."""
    params: dict[str, str | int] = {
        "date": date,
        "limit": _constants.PAGE_SIZE,
    }
    if page_token:
        params["page"] = page_token

    headers = {"x-api-key": api_key}

    logger.info(
        "Fetching page: endpoint=%s, date=%s, limit=%d",
        endpoint_url,
        date,
        _constants.PAGE_SIZE,
    )
    response = _request_with_retries(endpoint_url, headers, params, logger)
    response.raise_for_status()
    return response.json()
