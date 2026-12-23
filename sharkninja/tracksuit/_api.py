"""Tracksuit API v2 client.

The token goes in the Authorization header as it is. Tracksuit answers a
"Bearer" prefix with a 403.
"""

import base64
import concurrent.futures
import datetime
import json
import logging
import random
import threading
import time
from collections.abc import Sequence
from typing import Any

import requests

import dagster

from . import _constants, _requests

Body = dict[str, Any]

# Tracksuit sends no Retry-After header, so these wait with a backoff.
_RETRY_STATUSES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
_TRANSIENT_ERRORS: tuple[type[requests.RequestException], ...] = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
)
_MESSAGE_LENGTH = 200
# Tracksuit support can trace a failed call by this id.
_REQUEST_ID_HEADER = "x-amzn-RequestId"
_HINTS: dict[int, str] = {
    401: " The token is not valid or has expired.",
    403: (
        " The Tracksuit user cannot read this view, or the token has a"
        " Bearer prefix."
    ),
}


class TracksuitError(RuntimeError):
    """A Tracksuit call that failed and that a retry will not fix."""


class Client:
    """Calls Tracksuit for one run. All its threads share one request rate."""

    def __init__(
        self,
        token: str,
        logger: logging.Logger | dagster.DagsterLogManager,
        max_attempts: int = _constants.MAX_ATTEMPTS,
        timeout_seconds: float = _constants.REQUEST_TIMEOUT_SECONDS,
    ) -> None:
        if not token:
            raise ValueError(f"{_constants.TOKEN_ENV_VAR} is not set")
        self._headers = {"Authorization": token, "Accept": "application/json"}
        self._logger = logger
        self._max_attempts = max_attempts
        self._timeout_seconds = timeout_seconds
        self._pacer = _Pacer(_constants.REQUESTS_PER_SECOND)

    def get(self, path: str, params: Sequence[tuple[str, str]] = ()) -> Body:
        """The body of one call, with the list fields of every page."""
        body = self._get_page(path, list(params))
        pages = 1
        next_token = body.pop("next_token", None)
        while next_token:
            if pages >= _constants.MAX_PAGES:
                raise TracksuitError(
                    f"Tracksuit {path} has more than {pages} pages"
                )
            page = self._get_page(
                path, [*params, ("next_token", str(next_token))]
            )
            next_token = page.pop("next_token", None)
            for key, value in page.items():
                if isinstance(value, list):
                    body.setdefault(key, []).extend(value)
            pages += 1
        return body

    def fetch(
        self,
        calls: Sequence[_requests.Request],
        workers: int = _constants.WORKERS,
    ) -> list[Body]:
        """The bodies of many calls, in the order of the calls.

        The first call that fails stops the calls that have not started.
        """
        executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=max(1, workers)
        )
        try:
            futures = [
                executor.submit(self.get, call.path, call.params)
                for call in calls
            ]
            # Queued calls would spend the shared rate limit for nothing,
            # so stop them at the first failure.
            done, _ = concurrent.futures.wait(
                futures, return_when=concurrent.futures.FIRST_EXCEPTION
            )
            for future in done:
                error = future.exception()
                if error is not None:
                    raise error
            return [future.result() for future in futures]
        finally:
            executor.shutdown(cancel_futures=True)

    def _get_page(self, path: str, params: list[tuple[str, str]]) -> Body:
        """One page of a call. It retries rate limits and server errors."""
        reason = ""
        for attempt in range(1, self._max_attempts + 1):
            self._pacer.wait()
            try:
                response = requests.get(
                    f"{_constants.API_BASE_URL}{path}",
                    headers=self._headers,
                    params=params,
                    timeout=self._timeout_seconds,
                )
            except _TRANSIENT_ERRORS as error:
                reason = type(error).__name__
            else:
                if response.status_code == 200:
                    return _json_object(response, path)
                if response.status_code not in _RETRY_STATUSES:
                    raise TracksuitError(_describe(response, path, params))
                # Keep the API message and request id for the final error.
                reason = _describe(response, path, params)
            if attempt < self._max_attempts:
                wait = min(
                    2.0**attempt + random.uniform(0, 1),
                    _constants.MAX_BACKOFF_SECONDS,
                )
                self._logger.warning(
                    "Retrying Tracksuit %s %s in %.1fs after %s "
                    "(attempt %d of %d)",
                    path,
                    params,
                    wait,
                    reason,
                    attempt,
                    self._max_attempts,
                )
                time.sleep(wait)
        raise TracksuitError(
            f"Tracksuit {path} {params} failed {self._max_attempts} times. "
            f"The last failure was {reason}."
        )


def token_expires_at(token: str) -> datetime.datetime | None:
    """The expiry time in a Tracksuit token, or None if it has none.

    The token is a JWT. The function reads only its payload.
    It never logs the token.
    """
    try:
        payload = token.split(".")[1]
        claims = json.loads(
            base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        )
        return datetime.datetime.fromtimestamp(
            int(claims["exp"]), datetime.timezone.utc
        )
    except (IndexError, KeyError, TypeError, ValueError, OverflowError):
        return None


class _Pacer:
    """Keeps a minimum time between the starts of calls on all threads."""

    def __init__(self, calls_per_second: float) -> None:
        self._gap = 1.0 / calls_per_second
        self._lock = threading.Lock()
        self._last_start: float | None = None

    def wait(self) -> None:
        """Blocks until the next call may start.

        A thread holds the lock while it waits, so that threads start in turn.
        """
        with self._lock:
            if self._last_start is not None:
                pause = self._last_start + self._gap - time.monotonic()
                if pause > 0:
                    time.sleep(pause)
            self._last_start = time.monotonic()


def _json_object(response: requests.Response, path: str) -> Body:
    """The JSON object of a successful response."""
    try:
        body = response.json()
    except ValueError as error:
        raise TracksuitError(
            f"Tracksuit {path} did not return JSON"
        ) from error
    if not isinstance(body, dict):
        raise TracksuitError(f"Tracksuit {path} did not return an object")
    return body


def _describe(
    response: requests.Response, path: str, params: list[tuple[str, str]]
) -> str:
    """An error message for a failed call, without the token."""
    try:
        body = response.json()
    except ValueError:
        body = None
    message = ""
    if isinstance(body, dict):
        # The API gateway spells the key with a capital M.
        message = str(body.get("message") or body.get("Message") or "")
    message = (message or response.text)[:_MESSAGE_LENGTH].rstrip(".")
    return (
        f"Tracksuit returned {response.status_code} for {path} {params}: "
        f"{message}.{_HINTS.get(response.status_code, '')} Request id: "
        f"{response.headers.get(_REQUEST_ID_HEADER, 'none')}."
    )
