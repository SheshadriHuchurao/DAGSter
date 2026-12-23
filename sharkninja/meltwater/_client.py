"""Low-level HTTP client for the Meltwater API.

Retries, rate-limit accounting and error parsing. Knows nothing about saved
searches or analytics, so the domain calls in _api.py stay readable.
"""

import logging
import time
from typing import Any, Callable, Optional

import requests

from . import _constants

RATE_LIMIT_HEADERS: tuple[str, ...] = (
    "RateLimit-Day-Cost",
    "RateLimit-Day-Limit",
    "RateLimit-Day-Remaining",
    "RateLimit-Day-Reset",
    "RateLimit-Minute-Limit",
    "RateLimit-Minute-Remaining",
    "RateLimit-Minute-Reset",
    "X-RateLimit-Limit-Hour",
    "X-RateLimit-Remaining-Hour",
)

DAY_REMAINING_HEADER: str = "RateLimit-Day-Remaining"

# Preferred in order: the shortest window that tells us when to try again.
RESET_HEADERS: tuple[str, ...] = (
    "RateLimit-Minute-Reset",
    "RateLimit-Day-Reset",
)
RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})


def check_remaining_quota(
    rate_limits: dict[str, str],
    calls_still_needed: int,
    logger: logging.Logger,
) -> None:
    """Aborts mid-fan-out when the API's own counter cannot cover the rest.

    The daily quota is shared account-wide, so this sees spend the pre-flight
    check cannot. Failing here leaves the partition untouched.
    """
    raw = rate_limits.get(DAY_REMAINING_HEADER, "")
    if not raw.isdigit():
        # Warn, don't pass quietly - a skipped check looks like a passed one.
        logger.warning(
            f"Meltwater sent no usable {DAY_REMAINING_HEADER} header, so the "
            f"remaining-quota check is skipped for this call. Headers seen: "
            f"{sorted(rate_limits) or 'none'}"
        )
        return
    remaining = int(raw)
    logger.info(
        f"Meltwater quota: {remaining} API calls left today, "
        f"{calls_still_needed} still needed to finish this partition"
    )
    if remaining < calls_still_needed:
        raise RuntimeError(
            f"Meltwater reports {remaining} API calls left today but "
            f"{calls_still_needed} more are needed to finish this partition. "
            f"Aborting before a partial load: an incomplete competitive set "
            f"can silently bias downstream metrics. Rate-limit headers: "
            f"{rate_limits}"
        )
    if remaining < calls_still_needed * 2:
        logger.warning(
            f"Meltwater daily quota is running low: {remaining} calls left, "
            f"{calls_still_needed} still needed for this partition"
        )


def request_with_retries(
    url: str,
    api_key: str,
    params: dict[str, Any],
    logger: logging.Logger,
    json_body: Optional[dict[str, Any]] = None,
) -> requests.Response:
    """One request with retry on 429 / 5xx, honoring the RateLimit-*-Reset hints.

    Sends a POST when ``json_body`` is given, a GET otherwise. The quota
    guards live here, so every Meltwater call has to come through this.
    """
    headers = {_constants.API_KEY_HEADER: api_key}
    response: Optional[requests.Response] = None
    for attempt in range(_constants.MAX_RETRIES):
        if json_body is None:
            response = requests.get(
                url,
                headers=headers,
                params=params,
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
            )
        else:
            response = requests.post(
                url,
                headers=headers,
                params=params,
                json=json_body,
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
            )
        if response.status_code not in RETRYABLE_STATUS_CODES:
            log_quota(response, url, logger)
            return response

        rate_limits = rate_limit_headers(response)
        if rate_limits.get(DAY_REMAINING_HEADER) == "0":
            # Retrying cannot help before tomorrow, and a partial load would
            # leave incomplete downstream metrics. Stop now.
            raise RuntimeError(
                f"Meltwater daily API quota is exhausted "
                f"({DAY_REMAINING_HEADER}=0) while calling {url}. "
                f"Rate-limit headers: {rate_limits}"
            )

        if attempt == _constants.MAX_RETRIES - 1:
            logger.error(
                f"Giving up on {url} after {_constants.MAX_RETRIES} attempts "
                f"(status {response.status_code}); rate-limit headers: "
                f"{rate_limits or 'none'}"
            )
            break

        wait = retry_wait_seconds(response, attempt)
        logger.warning(
            f"Retrying {url} in {wait}s (attempt {attempt + 2} of "
            f"{_constants.MAX_RETRIES}, status {response.status_code}); "
            f"rate-limit headers: {rate_limits or 'none'}"
        )
        time.sleep(wait)
    assert response is not None
    return response


def retry_wait_seconds(response: requests.Response, attempt: int) -> int:
    """Seconds to wait before the next attempt.

    No Retry-After exists; ``*-Reset`` holds seconds remaining, not an epoch.
    Shortest window wins, clamped; falls back to exponential backoff.
    """
    for header in RESET_HEADERS:
        raw = response.headers.get(header, "")
        if raw.isdigit() and int(raw) > 0:
            return min(int(raw), _constants.MAX_RETRY_WAIT_SECONDS)
    return min(2**attempt, _constants.MAX_RETRY_WAIT_SECONDS)


def rate_limit_headers(response: requests.Response) -> dict[str, str]:
    """The subset of rate-limit headers actually present on a response."""
    return {
        name: response.headers[name]
        for name in RATE_LIMIT_HEADERS
        if name in response.headers
    }


# One of analytics_error / search_management_error: the two error families
# have different response shapes, so the caller picks the right parser.
ErrorDescriber = Callable[[requests.Response], str]


_DAY_LIMIT_HEADER: str = "RateLimit-Day-Limit"
_MINUTE_REMAINING_HEADER: str = "RateLimit-Minute-Remaining"
_MINUTE_LIMIT_HEADER: str = "RateLimit-Minute-Limit"
_DAY_RESET_HEADER: str = "RateLimit-Day-Reset"
_MINUTE_RESET_HEADER: str = "RateLimit-Minute-Reset"


def log_quota(
    response: requests.Response, url: str, logger: logging.Logger
) -> None:
    """Logs what quota is left after a call, and when each window resets.

    Runs on every call so a run's logs show the quota draining in real time,
    rather than only reporting it once the fan-out has finished.
    """
    limits = rate_limit_headers(response)
    if not limits:
        # /v3/searches sends no rate-limit headers at all.
        return

    def window(remaining: str, limit: str, reset: str) -> str:
        left = limits.get(remaining, "?")
        cap = limits.get(limit, "?")
        # *-Reset holds seconds remaining, not a Unix timestamp.
        secs = limits.get(reset)
        when = f", resets in {secs}s" if secs else ""
        return f"{left}/{cap} left{when}"

    logger.info(
        f"Meltwater quota after {url}: day "
        f"{window(DAY_REMAINING_HEADER, _DAY_LIMIT_HEADER, _DAY_RESET_HEADER)}"
        f"; minute {window(_MINUTE_REMAINING_HEADER, _MINUTE_LIMIT_HEADER, _MINUTE_RESET_HEADER)}"
    )


def raise_for_status(
    response: requests.Response,
    logger: logging.Logger,
    describe: ErrorDescriber,
) -> None:
    """Logs a decoded error description, then raises on a 4xx/5xx status."""
    if response.status_code >= 400:
        logger.error(
            f"Meltwater request to {response.url} failed with status "
            f"{response.status_code}: {describe(response)}"
        )
    response.raise_for_status()


def analytics_error(response: requests.Response) -> str:
    """A readable description of an analytics-family error response.

    ``errors`` is an object map keyed by parameter name.
    """
    try:
        body = response.json()
    except ValueError:
        return response.text[:500]
    if not isinstance(body, dict):
        return str(body)[:500]
    message = body.get("message", "")
    errors = body.get("errors") or {}
    if isinstance(errors, dict) and errors:
        details = "; ".join(
            f"{field}: {', '.join(str(m) for m in messages)}"
            for field, messages in errors.items()
        )
        return f"{message} ({details})"
    return str(message)


def search_management_error(response: requests.Response) -> str:
    """A readable description of a search-management-family error response.

    ``errors`` is an array here, not an object map - hence two parsers.
    """
    try:
        body = response.json()
    except ValueError:
        return response.text[:500]
    if not isinstance(body, dict):
        return str(body)[:500]
    error_type = body.get("type", "")
    errors = body.get("errors") or []
    if isinstance(errors, list) and errors:
        details = "; ".join(str(item) for item in errors)
        return f"{error_type} ({details})"
    return str(error_type)
