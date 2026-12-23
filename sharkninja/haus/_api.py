"""Haus Public API client.

The Haus Public API uses HTTP Basic authentication with a token_id /
token_secret pair (see the Token Management docs). Both values are passed in
by the asset from environment variables; this module never reads or logs them.

Two endpoints are used:
  GET /v1/experiments?org_id=...                 -> list of experiment objects
  GET /v1/experiments/{experiment_id}?org_id=... -> one experiment's results
"""

import logging
import time
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any, Optional

import requests
from requests.auth import HTTPBasicAuth

from . import _constants

# The docs publish no rate-limit policy; retry conservatively on 429/5xx.
# TODO(haus): confirm the real rate-limit behavior with the Haus MSM.
_MAX_RETRIES: int = 5
# Bound Retry-After: 0 retries at once and a large value stalls the run.
# An HTTP-date value is ignored and backoff is used.
_MIN_RETRY_WAIT_SECONDS: int = 1
_MAX_RETRY_WAIT_SECONDS: int = 300
# Transport failures worth another attempt, including a response cut off
# mid-body. Anything else (bad URL, bad scheme) is a bug and is not retried.
_TRANSIENT_ERRORS: tuple[type[Exception], ...] = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
)

# Rate-limit-related response headers to surface when we retry, so the real
# policy can be observed from logs (feeds the TODO above). Different gateways
# spell these differently, so we probe the common variants; matching is
# case-insensitive because requests' header mapping is.
_RATE_LIMIT_HEADERS: tuple[str, ...] = (
    "Retry-After",
    "RateLimit-Limit",
    "RateLimit-Remaining",
    "RateLimit-Reset",
    "X-RateLimit-Limit",
    "X-RateLimit-Remaining",
    "X-RateLimit-Reset",
)


def send_with_retries(
    send: Callable[[], requests.Response],
    url: str,
    logger: logging.Logger,
) -> requests.Response:
    """One request, retried on 429 / 5xx and on connection errors / timeouts.

    ``send``: performs the request. ``url``: used only in log messages.
    Honors Retry-After. After the last attempt the 429 / 5xx response is
    returned, and a connection error or timeout is re-raised.
    """
    response: Optional[requests.Response] = None
    for attempt in range(_MAX_RETRIES):
        is_last_attempt = attempt == _MAX_RETRIES - 1
        wait = 2**attempt
        try:
            response = send()
        except _TRANSIENT_ERRORS as error:
            if is_last_attempt:
                raise
            logger.warning("Retrying %s in %ss (%s)", url, wait, error)
            time.sleep(wait)
            continue
        if response.status_code != 429 and response.status_code < 500:
            return response
        if is_last_attempt:
            logger.warning(
                "Giving up on %s after %d attempts (status %s)",
                url,
                _MAX_RETRIES,
                response.status_code,
            )
            break
        retry_after = response.headers.get("Retry-After", "")
        if retry_after.isascii() and retry_after.isdigit():
            wait = min(
                max(int(retry_after), _MIN_RETRY_WAIT_SECONDS),
                _MAX_RETRY_WAIT_SECONDS,
            )
        logger.warning(
            "Retrying %s in %ss (status %s); rate-limit headers: %s",
            url,
            wait,
            response.status_code,
            _rate_limit_headers(response) or "none",
        )
        time.sleep(wait)
    assert response is not None
    return response


def _rate_limit_headers(response: requests.Response) -> dict[str, str]:
    """The subset of rate-limit-related headers actually present on a response."""
    return {
        name: response.headers[name]
        for name in _RATE_LIMIT_HEADERS
        if name in response.headers
    }


def _request_with_retries(
    url: str,
    auth: HTTPBasicAuth,
    params: dict[str, Any],
    logger: logging.Logger,
) -> requests.Response:
    """One GET with retry on 429 / 5xx, honoring Retry-After when present."""
    return send_with_retries(
        lambda: requests.get(
            url,
            auth=auth,
            params=params,
            timeout=_constants.REQUEST_TIMEOUT_SECONDS,
        ),
        url,
        logger,
    )


def list_experiment_ids(
    auth: HTTPBasicAuth, org_id: str, logger: logging.Logger
) -> list[Any]:
    """Returns the list of experiments for the organization.

    GET /v1/experiments returns ``{"data": [{...}, ...]}`` - a list of
    experiment metadata OBJECTS (each with an ``experiment_id`` field), not
    bare ids. Callers extract ``experiment_id`` from each object.
    """
    response = _request_with_retries(
        _constants.EXPERIMENTS_ENDPOINT, auth, {"org_id": org_id}, logger
    )
    response.raise_for_status()
    body = response.json()
    # ``.get("data", [])`` only defaults when the key is absent; the API can
    # also return ``{"data": null}``, so coalesce a null value to [] as well.
    experiments = body.get("data") or []
    logger.info("Haus returned %d experiments", len(experiments))
    return experiments


def fetch_experiment_result(
    auth: HTTPBasicAuth,
    org_id: str,
    experiment_id: Any,
    logger: logging.Logger,
) -> Optional[dict[str, Any]]:
    """Returns the detailed results for a single experiment, or None.

    GET /v1/experiments/{experiment_id} returns ``{"data": {...}}``; the inner
    object is returned, with ``experiment_id`` ensured on it so it can be
    pulled into the Snowflake ``experiment_id`` column even if the API omits it
    from the body.

    Experiments that have no results yet (e.g. status ``design_ready`` /
    ``created`` / ``upcoming``) return 404; those are skipped (None) rather than
    aborting the whole run. Other error statuses still raise.
    """
    url = f"{_constants.EXPERIMENTS_ENDPOINT}/{experiment_id}"
    response = _request_with_retries(url, auth, {"org_id": org_id}, logger)
    if response.status_code == 404:
        logger.warning(
            "No results for experiment %s (404); skipping", experiment_id
        )
        return None
    response.raise_for_status()
    record: dict[str, Any] = response.json().get("data", {})
    if isinstance(record, dict):
        record.setdefault("experiment_id", experiment_id)
    return record


def fetch_experiments(
    token_id: str,
    token_secret: str,
    org_id: str,
    logger: logging.Logger,
) -> list[dict[str, Any]]:
    """Fetches the experiment list and nests each one's detail, in memory.

    Returns a list with one object per experiment: the list metadata fields
    (experiment_id, name, status, dates, ...) plus an ``experiment_results``
    key holding that experiment's full detail payload (or None when it has no
    results yet) and a ``_retrieved_at`` UTC timestamp marking when the API was
    called. The caller serializes this to JSON and uploads it to S3; the
    pipeline never writes to local disk. Snowflake loads it with
    ``STRIP_OUTER_ARRAY = TRUE`` so each array element becomes one row;
    ``_retrieved_at`` is pulled into its own column and stripped from json_data.

    Args:
        token_id: Haus Basic-auth token id (from an env var).
        token_secret: Haus Basic-auth token secret (from an env var).
        org_id: The Haus organization id (UUID).
        logger: Logger for progress messages.

    Returns:
        One dict per experiment (metadata + nested ``experiment_results`` +
        ``_retrieved_at``).
    """
    auth = HTTPBasicAuth(token_id, token_secret)
    # Single run-level timestamp marking when this pull hit the Haus API.
    retrieved_at = datetime.now(timezone.utc).isoformat()
    experiments = list_experiment_ids(auth, org_id, logger)

    records: list[dict[str, Any]] = []
    for experiment in experiments:
        # The list endpoint returns metadata objects; pull the id out of each.
        experiment_id = (
            experiment.get("experiment_id")
            if isinstance(experiment, dict)
            else experiment
        )
        logger.info("Fetching results for experiment %s", experiment_id)
        detail = fetch_experiment_result(auth, org_id, experiment_id, logger)

        # One row per experiment: metadata + nested detail + retrieval stamp.
        record = (
            dict(experiment)
            if isinstance(experiment, dict)
            else {"experiment_id": experiment_id}
        )
        record[_constants.RESULTS_KEY] = detail
        record[_constants.RETRIEVED_AT_KEY] = retrieved_at
        records.append(record)

    logger.info(
        "Fetched %d experiments (%d with results)",
        len(records),
        sum(1 for r in records if r.get(_constants.RESULTS_KEY) is not None),
    )
    return records
