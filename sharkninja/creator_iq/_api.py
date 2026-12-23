"""CreatorIQ API client.

The API key gives full write access to the CreatorIQ instance, so this client
only ever sends GET requests.
"""

import concurrent.futures
import dataclasses
import datetime
import email.utils
import logging
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import requests

from . import _constants

Record = dict[str, Any]


class CreatorIQError(RuntimeError):
    """The API failed, or returned an answer the pipeline cannot use."""


class CreatorIQAuthError(CreatorIQError):
    """The API key was rejected. Every later call would fail the same way."""


@dataclasses.dataclass(frozen=True)
class CampaignResult:
    """The records of one per-campaign table for one campaign."""

    campaign_id: str
    records: list[Record]
    complete: bool
    found: int = 0
    total: int = 0


def fetch_table(
    table: _constants.Table, api_key: str, logger: logging.Logger
) -> list[Record]:
    """Every record of a table that is read as one collection.

    A short collection would flag the missing rows as deleted, so it fails.
    """
    if table.name in _CURSOR_TABLES:
        return _fetch_cursor_pages(api_key, table.path, logger)
    shape = _COLLECTION_SHAPES[table.name]
    records, total = _walk_pages(api_key, table.path, shape, logger)
    found = _distinct_count(records, shape.key_field)
    if found < total:
        raise CreatorIQError(
            f"CreatorIQ returned {found} of {total} records from {table.path}"
        )
    return records


def fetch_per_campaign(
    table: _constants.Table,
    api_key: str,
    campaign_ids: list[str],
    logger: logging.Logger,
) -> Iterator[CampaignResult]:
    """One result per campaign. A failed campaign comes back incomplete.

    A rejected key or too many failed campaigns stop the fetch.
    """
    shape = _PER_CAMPAIGN_SHAPES[table.name]
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=_constants.CAMPAIGN_FETCH_WORKERS
    )
    failed = 0
    try:
        futures = {
            executor.submit(
                _fetch_campaign, api_key, table.path, shape, cid, logger
            ): cid
            for cid in campaign_ids
        }
        for future in concurrent.futures.as_completed(futures):
            # Pop drops the future, so its records are freed once written.
            campaign_id = futures.pop(future)
            try:
                result = future.result()
            except CreatorIQAuthError:
                raise
            except CreatorIQError as error:
                failed += 1
                logger.warning(
                    "Skipped campaign %s for %s: %s",
                    campaign_id,
                    table.name,
                    error,
                )
                if failed > _constants.MAX_FAILED_CAMPAIGNS:
                    raise CreatorIQError(
                        f"{failed} campaigns failed for {table.name}, "
                        f"which points to a bad request: {error}"
                    ) from error
                yield CampaignResult(campaign_id, [], complete=False)
                continue
            if not result.complete:
                logger.warning(
                    "Campaign %s returned %d of %d %s records",
                    campaign_id,
                    result.found,
                    result.total,
                    table.name,
                )
            yield result
    finally:
        # Avoid API calls from queued campaigns after an error or an abandoned
        # fetch. Campaigns already running still finish.
        executor.shutdown(cancel_futures=True)


def requests_sent() -> int:
    """The API requests sent by this process so far, retries included."""
    return _LIMITER.requests_sent


def distinct_campaign_ids(campaigns: list[Record]) -> list[str]:
    """The distinct campaign ids, as strings, in a stable order."""
    ids = {str(c["CampaignId"]) for c in campaigns if c.get("CampaignId")}
    return sorted(ids, key=int)


def get(
    api_key: str,
    path: str,
    params: dict[str, Any],
    logger: logging.Logger,
) -> Record:
    """One GET request, retried on errors that a second try can fix."""
    url = f"{_constants.API_BASE_URL}{path}"
    headers = {
        _constants.API_KEY_HEADER: api_key,
        "Accept": "application/json",
    }
    last_error: Exception | None = None
    last_reason = "no attempt made"
    retry_response: requests.Response | None = None
    for attempt in range(_constants.MAX_RETRIES):
        if attempt:
            _wait_before_retry(
                retry_response, attempt, path, last_reason, logger
            )
            retry_response = None
        _LIMITER.acquire()
        try:
            response = requests.get(
                url,
                headers=headers,
                params=params,
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
            )
        except requests.exceptions.RequestException as error:
            last_error = error
            last_reason = type(error).__name__
            continue
        status = response.status_code
        if status < 400:
            try:
                body = response.json()
            except ValueError:
                # A gateway page can come back with a 200, so try again.
                last_reason = f"status {status} with a body that is not JSON"
                continue
            # A campaign with no creators answers [], which means 0 records.
            if body == []:
                return {"total": 0}
            _raise_for_api_error(body, path)
            return body
        message = _error_message(response)
        last_reason = f'status {status} "{message}"'
        if status in (401, 403):
            raise CreatorIQAuthError(
                f"CreatorIQ rejected the API key ({last_reason}): {path}"
            )
        if _is_retryable(status, message):
            retry_response = response
            continue
        raise CreatorIQError(f"CreatorIQ answered {last_reason}: {path}")
    raise CreatorIQError(
        f"CreatorIQ API failed after {_constants.MAX_RETRIES} attempts "
        f"({last_reason}): {path}"
    ) from last_error


def _fetch_campaign(
    api_key: str,
    path_template: str,
    shape: "_OffsetShape",
    campaign_id: str,
    logger: logging.Logger,
) -> CampaignResult:
    """One campaign's records, read a second time if any are missing."""
    path = path_template.format(campaign_id=campaign_id)
    records, total = _walk_pages(api_key, path, shape, logger)
    if _distinct_count(records, shape.key_field) < total:
        again, again_total = _walk_pages(api_key, path, shape, logger)
        # Keep the higher total, so an empty second read cannot look complete.
        total = max(total, again_total)
        if _distinct_count(again, shape.key_field) >= _distinct_count(
            records, shape.key_field
        ):
            records = again
    for record in records:
        record[_constants.CAMPAIGN_ID_KEY] = campaign_id
    found = _distinct_count(records, shape.key_field)
    return CampaignResult(campaign_id, records, found >= total, found, total)


def _walk_pages(
    api_key: str, path: str, shape: "_OffsetShape", logger: logging.Logger
) -> tuple[list[Record], int]:
    """All pages of a page-numbered endpoint, and the total it reports."""
    records: list[Record] = []
    seen: set[str] = set()
    total = 0
    page = 1
    while True:
        params: dict[str, Any] = {}
        if shape.page_param:
            params = {
                shape.page_param: page,
                shape.size_param: shape.page_size,
            }
        if shape.order:
            params["order"] = shape.order
        body = get(api_key, path, params, logger)
        page_records = shape.records(body)
        # The largest total wins, so an empty later page cannot make it 0.
        total = max(total, shape.total(body))
        records.extend(page_records)
        new_keys = _keys(page_records, shape.key_field) - seen
        seen |= new_keys
        # Pages can repeat rows, so count distinct keys.
        # Stop on a page with no new key to prevent an endless loop.
        if not shape.page_param or not new_keys or len(seen) >= total:
            return records, total
        page += 1


def _fetch_cursor_pages(
    api_key: str, path: str, logger: logging.Logger
) -> list[Record]:
    """All pages of a Payments endpoint, which pages by cursor."""
    records: list[Record] = []
    cursor: str | None = None
    seen: set[str] = set()
    while True:
        params: dict[str, Any] = {
            "PageSize": _constants.PAYMENTS_PAGE_SIZE,
            "Direction": "forward",
            "SortOrder": "asc",
            "SortField": "CreatedAt",
        }
        if cursor:
            params["Cursor"] = cursor
        body = get(api_key, path, params, logger)
        data = body.get("Data")
        pagination = (body.get("Metadata") or {}).get("Pagination") or {}
        has_next = pagination.get("HasNextPage")
        # A page without these would end the read early and flag rows deleted.
        if not isinstance(data, list) or not isinstance(has_next, bool):
            raise CreatorIQError(
                f"CreatorIQ returned a malformed page on {path}"
            )
        records.extend(data)
        if not has_next:
            return records
        next_cursor = pagination.get("EndCursor")
        if not next_cursor or next_cursor in seen:
            raise CreatorIQError(
                f"CreatorIQ gave no new page cursor on {path}"
            )
        seen.add(next_cursor)
        cursor = next_cursor


def _wait_before_retry(
    response: requests.Response | None,
    attempt: int,
    path: str,
    reason: str,
    logger: logging.Logger,
) -> None:
    """Waits before a retry. Uses the Retry-After header when it is present."""
    retry_after = (
        response.headers.get("Retry-After", "") if response is not None else ""
    )
    requested = _retry_after_seconds(retry_after)
    wait = min(
        2**attempt if requested is None else requested,
        _constants.RETRY_BACKOFF_CAP_SECONDS,
    )
    logger.warning("Retrying %s after %s in %.0fs", path, reason, wait)
    time.sleep(wait)


def _retry_after_seconds(header: str) -> float | None:
    """The wait a Retry-After header asks for: seconds or an HTTP date."""
    if header.isdigit():
        return float(header)
    try:
        when = email.utils.parsedate_to_datetime(header)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=datetime.timezone.utc)
    now = datetime.datetime.now(datetime.timezone.utc)
    return max(0.0, (when - now).total_seconds())


def _is_retryable(status: int, message: str) -> bool:
    """True for a 429, a 5xx, or a 400 that is a passing server error."""
    if status == 400:
        return message.startswith(_PASSING_400_MESSAGE)
    return status == 429 or status >= 500


def _error_message(response: requests.Response) -> str:
    """The message in a CreatorIQ error body, or the start of the raw text."""
    try:
        body = response.json()
    except ValueError:
        body = None
    message = _body_message(body)
    return message or str(response.text or "")[:_ERROR_MESSAGE_LENGTH]


def _body_message(body: Any) -> str:
    """The message inside a typed CreatorIQ error body, or an empty string."""
    if not isinstance(body, dict):
        return ""
    detail = body.get(str(body.get("type")))
    if isinstance(detail, dict) and detail.get("message"):
        return str(detail["message"])[:_ERROR_MESSAGE_LENGTH]
    return ""


def _raise_for_api_error(body: Any, path: str) -> None:
    """Raises when the body is not an object or is an error object."""
    if not isinstance(body, dict):
        raise CreatorIQError(
            f"CreatorIQ returned a non-object body from {path}"
        )
    error_type = body.get("type")
    if isinstance(error_type, str) and error_type.endswith("Exception"):
        raise CreatorIQError(
            f"CreatorIQ returned {error_type} from {path}: "
            f'"{_body_message(body)}"'
        )


def _distinct_count(records: list[Record], key_field: str) -> int:
    """The number of distinct record ids, so a repeated row counts once."""
    return len(_keys(records, key_field))


def _keys(records: list[Record], key_field: str) -> set[str]:
    """The distinct record ids, as text."""
    return {str(r[key_field]) for r in records if r.get(key_field) is not None}


def _required_int(body: Record, *path: str) -> int:
    """An integer field that must be present, such as a reported total."""
    value: Any = body
    for key in path:
        value = value.get(key) if isinstance(value, dict) else None
    if value is None:
        raise CreatorIQError(f"CreatorIQ response has no {'.'.join(path)}")
    return int(value)


def _unwrap(body: Record, collection_key: str, item_key: str) -> list[Record]:
    """The records inside a CRM collection, which wraps each one."""
    return [
        item[item_key]
        for item in body.get(collection_key) or []
        if isinstance(item, dict) and isinstance(item.get(item_key), dict)
    ]


def _campaign_publishers(body: Record) -> list[Record]:
    """Campaign creator rows, which sit under numeric keys.

    The other keys hold campaign-level settings, kept on every row.
    """
    collection = body.get("CampaignPublisher") or {}
    if not isinstance(collection, dict):
        return []
    context = {k: v for k, v in collection.items() if not k.isdigit()}
    return [
        row | {_constants.CAMPAIGN_CONTEXT_KEY: context}
        for key, row in collection.items()
        if key.isdigit() and isinstance(row, dict)
    ]


def _publisher_profiles(body: Record) -> list[Record]:
    """Creator profiles with the contact fields removed."""
    return [
        {
            key: value
            for key, value in profile.items()
            if key not in _constants.CONTACT_FIELDS
        }
        for profile in _unwrap(body, "PublisherCollection", "Publisher")
    ]


def _activity_items(body: Record) -> list[Record]:
    """Campaign posts with their metrics."""
    return list((body.get("CampaignActivity") or {}).get("items") or [])


def _crm_total(body: Record) -> int:
    """The record count a CRM collection reports."""
    return _required_int(body, "total")


def _profiles_total(body: Record) -> int:
    """The profile count. publishersList answers only "href" for no creators."""
    if body.keys() == {"href"}:
        return 0
    return _crm_total(body)


@dataclasses.dataclass(frozen=True)
class _OffsetShape:
    """How one page-numbered endpoint names its parameters and fields.

    An empty page_param means the endpoint returns everything in one call.
    """

    page_param: str
    size_param: str
    page_size: int
    key_field: str
    records: Callable[[Record], list[Record]]
    total: Callable[[Record], int]
    order: str = ""


class _RateLimiter:
    """Spaces requests evenly so the key's per-second limit is not hit."""

    def __init__(self, requests_per_second: float) -> None:
        self._min_interval = 1.0 / requests_per_second
        self._lock = threading.Lock()
        self._next_allowed = 0.0
        self.requests_sent = 0

    def acquire(self) -> None:
        """Blocks until this caller's slot is due.

        The lock is held while waiting, so late callers cannot bunch up.
        """
        with self._lock:
            delay = self._next_allowed - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            # Late wakeups must not shorten the gap before the next caller.
            self._next_allowed = time.monotonic() + self._min_interval
            self.requests_sent += 1


# Module-level, so every thread in the run shares one request rate.
_LIMITER = _RateLimiter(_constants.MAX_REQUESTS_PER_SECOND)

# CreatorIQ answers a passing server error with a 400 that starts like this.
_PASSING_400_MESSAGE = "Oops! Something went wrong"
_ERROR_MESSAGE_LENGTH = 150

_CURSOR_TABLES: frozenset[str] = frozenset(
    {_constants.PAYABLES.name, _constants.PAYOUTS.name}
)

_COLLECTION_SHAPES: dict[str, _OffsetShape] = {
    _constants.CAMPAIGNS.name: _OffsetShape(
        page_param="page",
        size_param="size",
        page_size=_constants.CAMPAIGNS_PAGE_SIZE,
        key_field="CampaignId",
        records=lambda body: _unwrap(body, "CampaignCollection", "Campaign"),
        total=_crm_total,
    ),
    _constants.TRANSACTIONS.name: _OffsetShape(
        page_param="Page",
        size_param="PageSize",
        page_size=_constants.TRANSACTIONS_PAGE_SIZE,
        key_field="CiqTransactionId",
        records=lambda body: list(body.get("data") or []),
        total=lambda body: _required_int(body, "count"),
    ),
    _constants.DIVISIONS.name: _OffsetShape(
        page_param="",
        size_param="",
        page_size=0,
        key_field="Id",
        records=lambda body: _unwrap(body, "DivisionsCollection", "Division"),
        total=_crm_total,
    ),
    _constants.BRANDS.name: _OffsetShape(
        page_param="",
        size_param="",
        page_size=0,
        key_field="BrandId",
        records=lambda body: _unwrap(body, "BrandCollection", "Brand"),
        total=_crm_total,
    ),
}

_PER_CAMPAIGN_SHAPES: dict[str, _OffsetShape] = {
    _constants.CAMPAIGN_PUBLISHERS.name: _OffsetShape(
        page_param="page",
        size_param="size",
        page_size=_constants.CAMPAIGN_PUBLISHERS_PAGE_SIZE,
        key_field="PublisherId",
        records=_campaign_publishers,
        total=_crm_total,
    ),
    _constants.CAMPAIGN_PUBLISHER_PROFILES.name: _OffsetShape(
        page_param="page",
        size_param="size",
        page_size=_constants.CAMPAIGN_PUBLISHERS_PAGE_SIZE,
        key_field="PublisherId",
        records=_publisher_profiles,
        total=_profiles_total,
        # Not in the API docs. Without it, pages overlap and lose creators.
        order="PublisherId",
    ),
    _constants.CAMPAIGN_ACTIVITY.name: _OffsetShape(
        page_param="page",
        size_param="size",
        page_size=_constants.CAMPAIGN_ACTIVITY_PAGE_SIZE,
        key_field="Id",
        records=_activity_items,
        total=lambda body: _required_int(
            body, "CampaignActivity", "pagination", "total_items"
        ),
    ),
}
