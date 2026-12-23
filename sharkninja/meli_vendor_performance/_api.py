"""A client for the Mercado Libre vendor report.

Documentation: <https://developers.mercadolibre.com.ar/en_us/vendor-performance-indicators>
"""

import datetime
import email.utils
import functools
import logging
import threading
import time
from collections.abc import Callable
from typing import Any

import requests

from sharkninja.meli_vendor_performance import _constants

_HTTP_OK = 200
_HTTP_ACCEPTED = 202
_HTTP_UNAUTHORIZED = 401
_HTTP_SUCCESS = range(200, 300)


class MeliApiError(Exception):
    """An error which the Mercado Libre API caused."""


class ReportNotReadyError(MeliApiError):
    """The API did not finish the report in time."""


def fetch_weekly_report(
    client_id: str,
    client_secret: str,
    week_start: datetime.date,
    logger: logging.Logger,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Fetches the report of the week which starts on a Monday.

    Args:
        client_id: The identifier of the Mercado Libre application.
        client_secret: The secret of the Mercado Libre application.
        week_start: The Monday which starts the week of the report.
        logger: A logger. It never receives a credential or a response body.
        sleep: Waits for a number of seconds. Tests replace it.

    Returns:
        A dictionary with the keys `status`, `data` (without the products),
        `products` (all the rows of all the pages) and `total`.

    Raises:
        MeliApiError: The API answered with an error, or the report is of
            another week.
        ReportNotReadyError: The report was not ready in time.
    """
    if week_start.weekday() != 0:
        raise ValueError(f"{week_start} is not a Monday")
    session = _Session(client_id, client_secret, logger, sleep)
    request_date = week_start + datetime.timedelta(
        days=_constants.REQUEST_DATE_OFFSET_DAYS
    )
    return _fetch_all_pages(session, request_date, week_start, logger)


class _RateLimiter:
    """Spaces the start of requests. All sessions of one process share it."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._last_request_at: float | None = None
        self._lock = threading.Lock()

    def wait_for_turn(self, sleep: Callable[[float], None]) -> None:
        """Waits for the minimum time between two requests."""
        with self._lock:
            now = self._clock()
            if self._last_request_at is not None:
                wait = _constants.MIN_SECONDS_BETWEEN_REQUESTS - (
                    now - self._last_request_at
                )
                if wait > 0:
                    sleep(wait)
                    now = self._clock()
            self._last_request_at = now


# Runs in other processes do not share this limiter. The retries handle 429.
_RATE_LIMITER = _RateLimiter()


class _Session:
    """An authenticated session which obeys the rate limit."""

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        logger: logging.Logger,
        sleep: Callable[[float], None],
    ) -> None:
        self._client_id = client_id
        self._client_secret = client_secret
        self._logger = logger
        self._sleep = sleep
        self._http = requests.Session()
        self._token: str | None = None

    def get_json(
        self, path: str, params: dict[str, str]
    ) -> tuple[int, dict[str, Any]]:
        """Sends a GET request and retries temporary errors.

        Returns:
            The status, and the JSON body if the status is 200.

        Raises:
            MeliApiError: The API kept failing, or sent no JSON in a 200.
        """
        refreshed = False
        while True:
            token = self._get_token()
            response = self._send_with_retries(
                functools.partial(
                    self._http.get,
                    f"{_constants.API_BASE_URL}{path}",
                    params=params,
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Accept": "application/json",
                    },
                    timeout=_constants.REQUEST_TIMEOUT_SECONDS,
                ),
                path,
            )
            status = response.status_code
            # One new token for a 401. It has its own budget.
            if status == _HTTP_UNAUTHORIZED and not refreshed:
                refreshed = True
                self._token = None
                continue
            if status in _HTTP_SUCCESS:
                return status, _read_json(response, status)
            # A response body can contain business data, so do not log it.
            raise MeliApiError(f"The API answered HTTP {status} for {path}")

    def _get_token(self) -> str:
        """Returns the access token. It gets a token if it has none."""
        if self._token is None:
            self._token = self._request_token()
        return self._token

    def _request_token(self) -> str:
        """Requests a token for the application itself."""
        response = self._send_with_retries(
            functools.partial(
                self._http.post,
                f"{_constants.API_BASE_URL}{_constants.TOKEN_PATH}",
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                },
                headers={"Accept": "application/json"},
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
            ),
            "the token",
        )
        body = _token_body(response)
        if response.status_code != _HTTP_OK or "access_token" not in body:
            # Token errors can contain credentials, so allow only known codes.
            error = body.get("error")
            allowed_errors = (
                "invalid_request",
                "invalid_client",
                "invalid_grant",
                "unauthorized_client",
                "unsupported_grant_type",
                "invalid_scope",
            )
            error_code = (
                error
                if isinstance(error, str) and error in allowed_errors
                else "unknown"
            )
            raise MeliApiError(
                f"The token request failed (HTTP {response.status_code}, "
                f"error={error_code})"
            )
        return str(body["access_token"])

    def _send_with_retries(
        self, send: Callable[[], requests.Response], what: str
    ) -> requests.Response:
        """Sends a request. It retries timeouts, dropped links and 429, 5xx.

        Returns:
            The answer. After the last retry it can have a temporary status.

        Raises:
            MeliApiError: The request failed after the last retry.
        """
        attempt = 0
        while True:
            self._wait_for_turn()
            try:
                response = send()
            except (requests.Timeout, requests.ConnectionError) as error:
                if attempt >= _constants.MAX_RETRIES:
                    # The message of the error is not reported.
                    raise MeliApiError(
                        f"The request for {what} failed "
                        f"({type(error).__name__})"
                    ) from None
                delay = float(2**attempt)
            else:
                if (
                    response.status_code not in _constants.RETRYABLE_STATUSES
                    or attempt >= _constants.MAX_RETRIES
                ):
                    return response
                delay = _backoff_seconds(response, attempt)
            self._sleep(delay)
            attempt += 1

    def _wait_for_turn(self) -> None:
        """Waits so that requests start at least three seconds apart."""
        _RATE_LIMITER.wait_for_turn(self._sleep)

    def sleep(self, seconds: float) -> None:
        """Waits for a number of seconds."""
        self._sleep(seconds)


def _fetch_all_pages(
    session: _Session,
    request_date: datetime.date,
    week_start: datetime.date,
    logger: logging.Logger,
) -> dict[str, Any]:
    """Fetches every page of products and checks the week of each page."""
    first: dict[str, Any] | None = None
    products: list[dict[str, Any]] = []
    total = 0
    offset = 0
    while True:
        body = _get_page(session, request_date, offset)
        _check_week(body, week_start)
        if first is None:
            first = body
        rows = (body["data"].get("products") or {}).get("rows") or []
        products.extend(rows)
        paging = body.get("paging", {})
        total = paging.get("total", len(products))
        page_offset = paging.get("offset", offset)
        if (
            paging.get("offset_beyond_total")
            or not rows
            or page_offset + len(rows) >= total
        ):
            break
        next_offset = page_offset + paging.get("limit", _constants.PAGE_SIZE)
        if next_offset <= offset:
            raise MeliApiError("The API returned a page without advancing")
        offset = next_offset
    if first is None:
        raise MeliApiError("The API returned no page")
    if len(products) < total:
        raise MeliApiError(
            f"The API returned {len(products)} of {total} products"
        )
    logger.info("Fetched %d of %d products", len(products), total)
    head = {k: v for k, v in first["data"].items() if k != "products"}
    return {
        "status": first.get("status"),
        "data": head,
        "products": products,
        "total": total,
    }


def _get_page(
    session: _Session, request_date: datetime.date, offset: int
) -> dict[str, Any]:
    """Gets one page. It waits while the API generates the report."""
    params = {
        "date": request_date.isoformat(),
        "limit": str(_constants.PAGE_SIZE),
        "offset": str(offset),
    }
    for _ in range(_constants.MAX_POLLS):
        status, body = session.get_json(_constants.REPORT_PATH, params)
        if status == _HTTP_OK:
            return body
        if status == _HTTP_ACCEPTED:
            session.sleep(_constants.POLL_SECONDS)
            continue
        raise MeliApiError(f"The API answered an unexpected HTTP {status}")
    raise ReportNotReadyError(
        f"The report was still being generated after {_constants.MAX_POLLS} "
        "polls"
    )


def _check_week(page: dict[str, Any], week_start: datetime.date) -> None:
    """Raises an error if the page is not of the week asked for."""
    periods = {p.get("id"): p for p in page["data"].get("periods", [])}
    reported_start = (periods.get("WK") or {}).get("startDate")
    if reported_start != week_start.isoformat():
        raise MeliApiError(
            f"The report is of the week which starts on {reported_start}, "
            f"not on {week_start}"
        )


def _read_json(response: requests.Response, status: int) -> dict[str, Any]:
    """Returns the JSON body of a 200 answer. Other answers have no body."""
    if status != _HTTP_OK:
        return {}
    try:
        return response.json()
    except ValueError as error:
        raise MeliApiError(
            "The API answered HTTP 200 without a JSON body"
        ) from error


def _token_body(response: requests.Response) -> dict[str, Any]:
    """Returns the JSON body of a token answer, or an empty dict."""
    try:
        body = response.json() if response.content else {}
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _backoff_seconds(response: requests.Response, attempt: int) -> float:
    """Returns the seconds to wait. `Retry-After` has priority."""
    retry_after = response.headers.get("Retry-After", "")
    if retry_after.isdigit():
        return float(retry_after)
    try:
        retry_at = email.utils.parsedate_to_datetime(retry_after)
    except (TypeError, ValueError):
        return float(2**attempt)
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=datetime.timezone.utc)
    delay = retry_at - datetime.datetime.now(datetime.timezone.utc)
    return max(0.0, delay.total_seconds())
