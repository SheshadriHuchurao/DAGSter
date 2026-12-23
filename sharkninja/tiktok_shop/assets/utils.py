"""Utility functions for TikTok Shop assets."""

from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import pathlib
import time
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Mapping, Optional, Sequence
from urllib.parse import urlencode, urlparse

import requests
from dagster_aws import s3

import dagster
from dagster import EnvVar
from sharkninja.common import env_id

from .. import constants
from ..constants import EnvVars
from . import _rate_limit


@dataclass(frozen=True)
class _TikTokErrorMetadata:
    """Optional metadata describing a TikTok API error response."""

    status_code: Optional[int] = None
    payload: Optional[dict] = None
    wait_seconds: Optional[float] = None


@dataclass
class _PaginationState:
    """Mutable state tracked while downloading paginated data."""

    page_token: Optional[str] = None
    page_count: int = 0
    total_items: int = 0
    page_size_index: int = 0
    consecutive_failures: int = 0
    page_sizes: Sequence[int] = ()
    success_streak: int = 0


class _PaginatedDownloader:
    """Helper for downloading paginated API responses with retries."""

    def __init__(
        self,
        context,
        auth: ApiCredentials,
        params: DownloadParams,
        output_dir: pathlib.Path,
    ) -> None:
        self._context = context
        self._auth = auth
        self._params = params
        self._output_dir = output_dir
        self._state = _PaginationState(page_sizes=_derive_page_sizes(params))

    def download(self) -> pathlib.Path:
        """Download all pages in a single pagination walk.

        A ``total_count`` mismatch at the end of the walk is logged as a
        warning and the result is kept; live-shop churn makes exact equality
        unattainable on long walks, and drift self-heals on the next run
        either way -- a rebuild replaces the table wholesale, and a merge
        re-reads a window overlapping what it wrote last time.
        """

        self._output_dir.mkdir(exist_ok=True)
        return self._download_once()

    def _download_once(self) -> pathlib.Path:
        """One full pagination pass; a ``total_count`` mismatch is logged."""

        total_count: Optional[int] = None
        glitch_refetches = 0
        while True:
            data = self._fetch_with_retry()
            if (
                glitch_refetches < constants.GLITCH_PAGE_MAX_REFETCHES
                and self._is_glitch_page(data, total_count)
            ):
                glitch_refetches += 1
                wait_seconds = min(
                    constants.GLITCH_PAGE_BACKOFF_CAP_SECONDS,
                    2**glitch_refetches,
                )
                self._context.log.warning(
                    "Glitch page (no %s, total_count=0, no next_page_token)"
                    " after %s of %s records; refetching the same page "
                    "(retry %s of %s) in %s seconds.",
                    self._params.item_field,
                    self._state.total_items,
                    total_count,
                    glitch_refetches,
                    constants.GLITCH_PAGE_MAX_REFETCHES,
                    wait_seconds,
                )
                time.sleep(wait_seconds)
                continue
            glitch_refetches = 0
            reported_total = _process_page_result(
                self._context,
                self._output_dir,
                self._params,
                self._state,
                data,
            )
            if reported_total == 0 and self._state.total_items > 0:
                # A zero total alongside written records is a glitch page;
                # trusting it would fail the walk against nonsense.
                self._context.log.warning(
                    "Ignoring self-contradictory total_count=0 after "
                    "%s records.",
                    self._state.total_items,
                )
            elif reported_total is not None:
                total_count = reported_total

            if not self._state.page_token:
                break

        if total_count is not None and self._state.total_items != total_count:
            self._context.log.warning(
                "%s download wrote %s records but the API reported "
                "total_count=%s; keeping the result.",
                self._params.file_prefix.capitalize(),
                self._state.total_items,
                total_count,
            )

        self._context.log.info(
            "%s download completed: %s files with %s %s",
            self._params.file_prefix.capitalize(),
            self._state.page_count,
            self._state.total_items,
            self._params.item_field,
        )
        return self._output_dir

    def _is_glitch_page(self, data: dict, total_count: Optional[int]) -> bool:
        """Whether a page is a mid-walk glitch that would truncate the walk."""
        items, reported_total, next_page_token, _ = _parse_page(
            self._params, data
        )
        return is_glitch_page(
            items,
            reported_total,
            next_page_token,
            collected=self._state.total_items,
            trusted_total=total_count,
        )

    def _fetch_with_retry(self) -> dict:
        """Fetch a page, retrying with backoff when TikTok returns errors."""

        while True:
            try:
                data = _fetch_page(
                    self._auth,
                    self._params,
                    self._state.page_token,
                    self._state.page_sizes[self._state.page_size_index],
                )
            except TikTokAPIError as exc:
                self._state.success_streak = 0
                (
                    self._state.consecutive_failures,
                    self._state.page_size_index,
                ) = _handle_page_fetch_error(
                    self._context,
                    exc,
                    self._state.consecutive_failures,
                    self._state.page_size_index,
                    self._state.page_sizes,
                )
                continue

            self._state.consecutive_failures = 0
            self._state.success_streak += 1
            restored = _maybe_restore_page_size(
                self._context,
                self._state,
            )
            if restored:
                self._state.success_streak = 0
            return data


class TikTokAPIError(RuntimeError):
    """Exception raised when the TikTok API returns an error response."""

    def __init__(
        self,
        message: str,
        *,
        metadata: Optional[_TikTokErrorMetadata] = None,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        info = metadata or _TikTokErrorMetadata()
        self.status_code = info.status_code
        self.payload = info.payload or {}
        self.retryable = retryable
        self.wait_seconds = info.wait_seconds
        self.code = None
        if isinstance(self.payload, dict):
            code = self.payload.get("code")
            if isinstance(code, int):
                self.code = code


# Re-exported so the request helpers below, and ``_detail_common``, keep
# reading them from here. See
# :mod:`~sharkninja.tiktok_shop.assets._rate_limit` for why there are two.
_RATE_LIMITER = _rate_limit.DETAIL_RATE_LIMITER
_BULK_RATE_LIMITER = _rate_limit.BULK_RATE_LIMITER

# Single ``requests.Session`` reused across every TikTok Shop API call. HTTP
# keep-alive avoids a fresh TCP+TLS handshake per request, which is the
# dominant per-call cost when fanning out across thousands of items.
_HTTP_SESSION = requests.Session()


def _parse_retry_after(retry_after: Optional[str]) -> Optional[float]:
    """Return wait time in seconds from a Retry-After header value."""
    if not retry_after:
        return None

    try:
        seconds = float(retry_after)
    except ValueError:
        try:
            retry_time = parsedate_to_datetime(retry_after)
        except (TypeError, ValueError, OverflowError):
            return None
        now = datetime.datetime.now(datetime.timezone.utc)
        seconds = (retry_time - now).total_seconds()

    return max(0.0, seconds)


def _extract_payload(response: requests.Response) -> dict:
    """The parsed TikTok response body, or ``{}`` if unusable.

    The body may be empty, non-JSON, or a JSON value that is not an object
    (``null``, a list, a string). In all of those cases the caller cannot
    infer anything TikTok-specific from it.
    """
    try:
        parsed = response.json()
    except ValueError:
        return {}
    if isinstance(parsed, dict):
        return parsed
    return {}


# Codes that indicate a transient TikTok-side condition where a retry is
# appropriate:
#   36009002 / 36009007 - request timeout / temporary upstream failure
#   50001              - "missing or invalid request id" (returned with HTTP
#                        403 during transient signing/auth races; the same
#                        request typically succeeds on the next attempt)
RETRYABLE_TIKTOK_CODES = frozenset({36009002, 36009007, 50001})

# TikTok's throttling code. It arrives both with HTTP 429 and, confusingly,
# with HTTP 200 and a non-zero payload code.
_RATE_LIMIT_TIKTOK_CODE = 36009002

# Consecutive page-fetch failures tolerated before a paginated download
# fails. Transport-level failures (connect/read timeouts -- TikTok never
# answered, so there is no HTTP status) get a larger budget and a higher
# backoff ceiling than API-level errors: they usually signal a network
# outage between the runner and TikTok, and failing a pagination walk
# that is hundreds of pages deep forces a full re-download.
_MAX_CONSECUTIVE_TRANSPORT_FAILURES = 10
_API_BACKOFF_CAP_SECONDS = 60
_TRANSPORT_BACKOFF_CAP_SECONDS = 300


def error_from_response(
    response: requests.Response, message: str
) -> TikTokAPIError:
    """A ``TikTokAPIError`` describing an unsuccessful TikTok response.

    The parsed body is always attached so the TikTok payload code survives
    on non-200 responses too (transient codes such as 50001 arrive with
    HTTP 403, and 36009002 with HTTP 429). A throttled response carries the
    cooldown TikTok asked for in ``wait_seconds``, or ``None`` when it sent no
    ``Retry-After`` at all.
    """

    payload = _extract_payload(response)
    code = payload.get("code")
    wait_seconds: Optional[float] = None
    if response.status_code == 429 or code == _RATE_LIMIT_TIKTOK_CODE:
        # Left as ``None`` when the header is absent, which is what tells the
        # retry sites to back off exponentially instead. Substituting a
        # fallback number here silently disables the doubling.
        wait_seconds = _parse_retry_after(response.headers.get("Retry-After"))
    return TikTokAPIError(
        message,
        metadata=_TikTokErrorMetadata(
            status_code=response.status_code,
            payload=payload,
            wait_seconds=wait_seconds,
        ),
        retryable=response.status_code >= 500
        or response.status_code == 429
        or code in RETRYABLE_TIKTOK_CODES,
    )


def is_rate_limited(exc: TikTokAPIError) -> bool:
    """True when TikTok signalled throttling rather than a one-off failure."""

    return exc.status_code == 429 or exc.code == _RATE_LIMIT_TIKTOK_CODE


@dataclass(frozen=True)
class ApiCredentials:
    """Credentials required for TikTok Shop API calls."""

    access_token: str
    app_key: str
    app_secret: str
    shop_cipher: str


@dataclass(frozen=True)
class DownloadParams:
    """Parameters for a download request.

    ``item_field`` names the response field holding the record list and is
    only meaningful to a paginated walk, so it defaults to empty for the
    non-paginated endpoints served by :func:`fetch_single`.
    """

    uri: str
    file_prefix: str
    extra_query: Mapping[str, object]
    item_field: str = ""
    alternate_item_fields: tuple[str, ...] = ()
    body: Optional[dict[str, object]] = None

    @property
    def path(self) -> str:
        """API path derived from the URI, used for request signing."""
        return urlparse(self.uri).path

    @property
    def is_get(self) -> bool:
        """True when the request should use HTTP GET."""
        return self.body is None


def generate_sign(
    uri: str,
    queries: dict[str, str],
    secret: str,
    headers: Optional[dict[str, str]] | None = None,
    *,
    body_bytes: Optional[bytes] = None,
) -> str:
    """Generate the TikTok API signature.

    The signature is calculated over the request path, sorted query
    parameters, and optionally the request body. For ``GET`` requests the
    body should be omitted (``None``) so that only the path and query string
    are signed.

    When *body_bytes* is provided, those exact bytes are appended to the
    sign string to guarantee the signed content matches the wire content.
    """

    exclude_keys = {"access_token", "sign"}
    headers = headers or {}

    sorted_params = sorted(
        (str(k), str(v)) for k, v in queries.items() if k not in exclude_keys
    )
    param_string = "".join(f"{k}{v}" for k, v in sorted_params)
    pathname = urlparse(uri).path

    sign_string = f"{pathname}{param_string}"
    content_type = ""
    for k, v in headers.items():
        if k.lower() == "content-type":
            content_type = v.lower()
            break

    if body_bytes is not None and content_type != "multipart/form-data":
        sign_string += body_bytes.decode("utf-8")

    sign_string = f"{secret}{sign_string}{secret}"
    return hmac.new(
        secret.encode("utf-8"), sign_string.encode("utf-8"), hashlib.sha256
    ).hexdigest()


def refresh_access_token(context, env: EnvVars) -> str:
    """Refresh and return a TikTok access token."""

    app_key = EnvVar(env.app_key).get_value()
    app_secret = EnvVar(env.app_secret).get_value()
    refresh_token = EnvVar(env.refresh_token).get_value()

    params = {
        "app_key": app_key,
        "app_secret": app_secret,
        "refresh_token": refresh_token,
        "grant_type": "refresh_token",
    }

    url = f"https://auth.tiktok-shops.com/api/v2/token/refresh?{urlencode(params)}"

    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()

        if data.get("code") == 0 and "access_token" in data.get("data", {}):
            token = data["data"]["access_token"]
            context.log.info("Refreshed TikTok access token")
            return token
        raise RuntimeError(f"Unexpected response: {data}")

    except requests.RequestException as exc:
        context.log.error("Token refresh failed: %s", exc)
        raise RuntimeError(f"Request failed: {exc}") from exc


def _fetch_page(
    auth: ApiCredentials,
    params: DownloadParams,
    page_token: Optional[str],
    page_size: int,
) -> dict:
    """Fetch a single page of data from the TikTok API.

    Paced by the bulk limiter, which covers both shapes of caller: the
    paginated walks, and :func:`fetch_single` for an endpoint that answers
    a whole date range in one payload. TikTok throttles neither -- only the
    per-item detail endpoints, which go through :func:`_signed_get` and the
    detail limiter instead.
    """
    _BULK_RATE_LIMITER.wait()
    query_dict: dict[str, str] = {
        "app_key": auth.app_key,
        "timestamp": str(int(time.time())),
        **{
            str(k): str(v)
            for k, v in params.extra_query.items()
            if str(k) != "page_size"
        },
    }
    if page_size:
        query_dict["page_size"] = str(page_size)
    if page_token:
        query_dict["page_token"] = page_token

    headers = {
        "Content-Type": "application/json",
        "x-tts-access-token": auth.access_token,
    }

    if params.is_get:
        sign = generate_sign(params.path, query_dict, auth.app_secret, headers)
        body_bytes = None
    else:
        request_body = params.body or {}
        body_bytes = json.dumps(request_body).encode("utf-8")
        sign = generate_sign(
            params.path,
            query_dict,
            auth.app_secret,
            headers,
            body_bytes=body_bytes,
        )
    query_dict["sign"] = sign

    try:
        if params.is_get:
            response = _HTTP_SESSION.get(
                params.uri, headers=headers, params=query_dict, timeout=30
            )
        else:
            response = _HTTP_SESSION.post(
                params.uri,
                headers=headers,
                params=query_dict,
                data=body_bytes,
                timeout=30,
            )
    except requests.RequestException as exc:
        raise TikTokAPIError(
            f"Request failed: {exc}",
            retryable=True,
        ) from exc
    if response.status_code != 200:
        raise error_from_response(
            response, f"API Error: {response.status_code} | {response.text}"
        )

    payload = response.json()
    code = payload.get("code")
    if code not in (None, 0):
        raise error_from_response(response, f"API Error: {code} | {payload}")

    return payload


def download_paginated_data(
    context,
    *,
    auth: ApiCredentials,
    params: DownloadParams,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Download paginated data from the TikTok API."""
    downloader = _PaginatedDownloader(context, auth, params, output_dir)
    return downloader.download()


def fetch_single(
    context: dagster.AssetExecutionContext,
    *,
    auth: ApiCredentials,
    params: DownloadParams,
) -> dict:
    """One signed request's payload, for endpoints that do not paginate.

    Some endpoints answer a date range with a single complete payload and
    return no page token, so walking pages would be meaningless. Passing a
    falsy page size omits the ``page_size`` query parameter entirely, which
    those endpoints do not accept.

    Retries follow the same policy as a paginated walk -- transient
    conditions get the transport or API failure budget with exponential
    backoff -- because a caller looping over many days would otherwise lose
    every day already fetched to one blip. Errors the API marks
    non-retryable are raised on the first attempt so the caller can classify
    them.
    """

    consecutive_failures = 0
    while True:
        try:
            return _fetch_page(auth, params, None, 0)
        except TikTokAPIError as exc:
            consecutive_failures = _handle_single_fetch_error(
                context, exc, consecutive_failures
            )


def _handle_single_fetch_error(
    context: dagster.AssetExecutionContext,
    exc: TikTokAPIError,
    consecutive_failures: int,
) -> int:
    """Waits before retrying a non-paginated fetch, or re-raises it.

    Mirrors :func:`_handle_page_fetch_error` without the page-size ladder,
    which has no meaning for a request that sends no page size.
    """

    consecutive_failures += 1
    is_transport_error = exc.status_code is None
    max_failures = (
        _MAX_CONSECUTIVE_TRANSPORT_FAILURES
        if is_transport_error
        else constants.API_ERROR_MAX_RETRIES
    )
    if not exc.retryable or consecutive_failures > max_failures:
        raise exc
    backoff_cap = (
        _TRANSPORT_BACKOFF_CAP_SECONDS
        if is_transport_error
        else _API_BACKOFF_CAP_SECONDS
    )
    wait_seconds = _rate_limit.throttled_wait_seconds(
        exc.wait_seconds, consecutive_failures, backoff_cap
    )
    # The bulk limiter, matching the one ``_fetch_page`` waits on. A
    # non-paginated fetch is still a bulk request, so penalising the detail
    # limiter would leave this endpoint unpaced while stalling the detail
    # fetchers for an error they had no part in.
    _BULK_RATE_LIMITER.apply_backoff(wait_seconds)
    _log_retry(context, exc, wait_seconds, False, 0)
    time.sleep(wait_seconds)
    return consecutive_failures


def _derive_page_sizes(params: DownloadParams) -> list[int]:
    """Return the ordered page sizes to try for the given download."""
    raw_page_size = params.extra_query.get("page_size")
    try:
        initial_page_size = int(str(raw_page_size)) if raw_page_size else 100
    except ValueError:
        initial_page_size = 100

    unique_sizes: list[int] = []
    for candidate in (initial_page_size, 100, 50, 25, 10):
        if (
            candidate
            and candidate <= initial_page_size
            and candidate not in unique_sizes
        ):
            unique_sizes.append(candidate)
    return unique_sizes


def _handle_page_fetch_error(
    context,
    exc: TikTokAPIError,
    consecutive_failures: int,
    page_size_index: int,
    page_sizes: Sequence[int],
) -> tuple[int, int]:
    """Handle a TikTok API error when fetching a page."""
    consecutive_failures += 1
    is_transport_error = exc.status_code is None
    max_failures = (
        _MAX_CONSECUTIVE_TRANSPORT_FAILURES
        if is_transport_error
        else constants.API_ERROR_MAX_RETRIES
    )
    if not exc.retryable or consecutive_failures > max_failures:
        raise exc
    backoff_cap = (
        _TRANSPORT_BACKOFF_CAP_SECONDS
        if is_transport_error
        else _API_BACKOFF_CAP_SECONDS
    )
    next_index = _maybe_reduce_page_size(exc, page_size_index, page_sizes)
    wait_seconds = _rate_limit.throttled_wait_seconds(
        exc.wait_seconds, consecutive_failures, backoff_cap
    )
    # The bulk limiter, matching the one ``_fetch_page`` waits on: this
    # handler only sees errors from a paginated walk, so penalising the detail
    # limiter would stall the detail fetchers for an error they had no part in.
    _BULK_RATE_LIMITER.apply_backoff(wait_seconds)
    _log_retry(
        context,
        exc,
        wait_seconds,
        next_index != page_size_index,
        page_sizes[next_index],
    )
    time.sleep(wait_seconds)
    return consecutive_failures, next_index


def _maybe_reduce_page_size(
    exc: TikTokAPIError,
    page_size_index: int,
    page_sizes: Sequence[int],
) -> int:
    """Return the new page size index, reducing if repeated 5xx errors."""
    if (
        exc.status_code in {500, 502, 503, 504}
        and page_size_index < len(page_sizes) - 1
    ):
        return page_size_index + 1
    return page_size_index


def _maybe_restore_page_size(context, state: _PaginationState) -> bool:
    """Increase the page size after a streak of successful requests."""
    if state.page_size_index == 0:
        return False
    recovery_threshold = 3
    if state.success_streak < recovery_threshold:
        return False
    previous_size = state.page_sizes[state.page_size_index]
    state.page_size_index -= 1
    new_size = state.page_sizes[state.page_size_index]
    context.log.info(
        "Restoring TikTok API page size to %s after %s successful pages at %s.",
        new_size,
        recovery_threshold,
        previous_size,
    )
    return True


def _log_retry(
    context,
    exc: TikTokAPIError,
    wait_seconds: float,
    reduced_page_size: bool,
    page_size: int,
) -> None:
    """Log a retry message after a TikTok API failure."""
    if exc.status_code is None:
        context.log.warning(
            "TikTok API request transport error (%s). "
            "Retrying in %s seconds.",
            exc,
            wait_seconds,
        )
    elif is_rate_limited(exc):
        context.log.warning(
            "TikTok API rate limit reached (status %s, code=%s). "
            "Retrying in %s seconds.",
            exc.status_code,
            exc.code,
            wait_seconds,
        )
    elif reduced_page_size:
        context.log.warning(
            "TikTok API request failed with status %s (code=%s). "
            "Reducing page size to %s and retrying in %s seconds.",
            exc.status_code,
            exc.code,
            page_size,
            wait_seconds,
        )
    else:
        context.log.warning(
            "TikTok API request failed with status %s (code=%s). "
            "Retrying in %s seconds.",
            exc.status_code,
            exc.code,
            wait_seconds,
        )


def _process_page_result(
    context,
    output_dir: pathlib.Path,
    params: DownloadParams,
    state: _PaginationState,
    data: dict,
) -> Optional[int]:
    """Update pagination state, persist the page, and return total_count."""
    items, reported_total, next_page_token, item_field = _parse_page(
        params, data
    )
    state.page_count += 1
    state.total_items += len(items)

    _write_page_items(
        context,
        output_dir / f"{params.file_prefix}_page_{state.page_count}.json",
        items,
        item_field=item_field,
    )

    state.page_token = next_page_token
    return reported_total


def _parse_page(
    params: DownloadParams, data: dict
) -> tuple[Sequence[dict], Optional[int], Optional[str], str]:
    """The items, reported ``total_count``, ``next_page_token``, and item
    field name extracted from a single page response."""
    payload = data.get("data", {})
    reported_total: Optional[int] = None
    if isinstance(payload, dict):
        candidate = payload.get("total_count")
        if isinstance(candidate, int):
            reported_total = candidate
    items = payload.get(params.item_field)
    item_field = params.item_field
    if items is None:
        for alternate in params.alternate_item_fields:
            items = payload.get(alternate)
            if items is not None:
                item_field = alternate
                break
    if items is None:
        items = []
    return items, reported_total, payload.get("next_page_token"), item_field


def is_glitch_page(
    items: Sequence[dict],
    reported_total: Optional[int],
    next_page_token: Optional[str],
    *,
    collected: int,
    trusted_total: Optional[int],
) -> bool:
    """Whether a page is a mid-walk glitch that would truncate the walk.

    TikTok occasionally answers a mid-walk page request with a success
    payload carrying no items, ``total_count=0``, and no ``next_page_token``.
    Accepting it ends pagination early, so the caller refetches the same page
    token instead; the trusted ``total_count`` from earlier pages proves
    records remain.

    Shared by the file-based download walk and the ID-only walk. On products,
    which rebuilds, a truncated walk deletes the rows of every item it failed
    to see; on a merging dataset it under-refreshes instead. Neither is
    visible in a run that succeeds.
    """

    return (
        not items
        and reported_total == 0
        and not next_page_token
        and trusted_total is not None
        and 0 < collected < trusted_total
    )


def _write_page_items(
    context,
    file_path: pathlib.Path,
    items: Sequence[dict],
    *,
    item_field: str,
) -> None:
    """Persist a single page of paginated results."""

    with open(file_path, "w", encoding="utf-8") as json_file:
        json.dump(items, json_file, indent=2)
    context.log.info(
        "Saved %s with %s %s",
        file_path.name,
        len(items),
        item_field,
    )


def clear_json_files(directory: pathlib.Path) -> None:
    """Remove existing JSON files from the directory if it exists."""
    if directory.exists():
        for file in directory.glob("*.json"):
            file.unlink()


def _signed_get(
    auth: ApiCredentials,
    uri: str,
    path: str,
    extra_params: dict[str, str],
) -> requests.Response:
    """Sign and execute a GET request to the TikTok Shop API.

    Paced by the detail limiter. The only caller is the per-item detail
    fetcher, which is the endpoint family TikTok throttles.
    """
    _RATE_LIMITER.wait()
    query_dict: dict[str, str] = {
        "app_key": auth.app_key,
        "timestamp": str(int(time.time())),
        **extra_params,
    }
    sign = generate_sign(path, query_dict, auth.app_secret)
    query_dict["sign"] = sign
    headers = {
        "Content-Type": "application/json",
        "x-tts-access-token": auth.access_token,
    }
    return _HTTP_SESSION.get(
        uri, headers=headers, params=query_dict, timeout=30
    )


def inject_date_into_page_files(
    output_dir: pathlib.Path,
    file_prefix: str,
    day: datetime.date,
) -> None:
    """Add a ``date`` field to every record in the page files for a day.

    The performance list endpoints aggregate over the requested window and
    carry no per-record date, so the day the records were fetched for is
    stamped on before the files are uploaded.
    """

    for page_file in sorted(output_dir.glob(f"{file_prefix}_page_*.json")):
        with open(page_file, "r", encoding="utf-8") as fh:
            items = json.load(fh)
        for item in items:
            item["date"] = day.isoformat()
        with open(page_file, "w", encoding="utf-8") as fh:
            json.dump(items, fh, indent=2)


def upload_directory_to_s3(
    context,
    tiktok_s3_resource: s3.S3Resource,
    local_dir: pathlib.Path,
    env: EnvVars,
    s3_prefix: str,
) -> str:
    """Upload every JSON file in ``local_dir`` to an environment-scoped S3
    prefix, clearing that prefix first.

    The prefix is scoped by deployment environment via ``env_id.path``
    (``prod``, ``stg`` for branch deployments, or ``dev/<user>`` locally) so a
    branch deployment or local run never reads, overwrites, or clears the
    production shop's objects. The scoped prefix is returned so the Snowflake
    stage is created against the same location.
    """
    s3_client = tiktok_s3_resource.get_client()
    bucket = EnvVar(env.s3_bucket).get_value()

    scoped_prefix = "/".join(
        part
        # ``as_posix()`` rather than ``str()``: an S3 key always separates
        # with forward slashes, but ``env_id.path`` is a ``Path``, so on
        # Windows ``str()`` yields ``dev\\user`` and corrupts the key.
        for part in (env_id.path.as_posix().strip("/"), s3_prefix.strip("/"))
        if part
    )

    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=f"{scoped_prefix}/")
    deleted = False
    for page in pages:
        for obj in page.get("Contents", []):
            s3_client.delete_object(Bucket=bucket, Key=obj["Key"])
            deleted = True
    if deleted:
        context.log.info("Cleared existing objects at %s", scoped_prefix)

    for file in local_dir.glob("*.json"):
        key = f"{scoped_prefix}/{file.name}"
        s3_client.upload_file(str(file), bucket, key)
        context.log.info("Uploaded %s to s3://%s/%s", file, bucket, key)

    return scoped_prefix
