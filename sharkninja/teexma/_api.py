"""HTTP client for the TEEXMA TxBusinessRest API.

The client sends GET requests only, because the account can also write data.
"""

import concurrent.futures
import logging
import threading
import time
import urllib.parse
from collections.abc import Iterator, Sequence
from typing import Any, Optional

import requests

import dagster

from . import _constants

_ATTRIBUTE_PARAM = "attributeIds"
_OBJECT_PARAM = "objectIds"


class TeexmaError(RuntimeError):
    """A TEEXMA API call that did not succeed."""


class Client:
    """A TEEXMA API client that holds one bearer token per run."""

    def __init__(
        self,
        username: Optional[str],
        password: Optional[str],
        logger: logging.Logger | dagster.DagsterLogManager,
    ) -> None:
        if not username or not password:
            raise TeexmaError(
                f"{_constants.USERNAME_ENV_VAR} and "
                f"{_constants.PASSWORD_ENV_VAR} must be set"
            )
        self._credentials = {"login": username, "password": password}
        self._logger = logger
        self._local = threading.local()
        self._token_lock = threading.Lock()
        self._token: Optional[str] = None
        self._relogins = 0
        # A failed login, kept so that other threads do not send the same login again.
        self._login_error: Optional[TeexmaError] = None

    def login(self) -> None:
        """Gets a bearer token valid for one day.

        Tries MAX_LOGIN_ATTEMPTS times on transient errors.
        A failed login raises again on later calls.
        """
        if self._login_error is not None:
            raise self._login_error
        try:
            self._token = self._new_token()
        except TeexmaError as error:
            self._login_error = error
            raise
        self._logger.info("Logged in to TEEXMA")

    def _new_token(self) -> str:
        """A new token from the login endpoint."""
        response = self._post_login()
        if response.status_code != 200:
            raise TeexmaError(
                f"TEEXMA login failed with status {response.status_code} "
                f"({_error_label(response)})"
            )
        payload = _json(response)
        if not isinstance(payload, dict):
            raise TeexmaError("TEEXMA login returned an unexpected body")
        body = payload.get("response") or {}
        if not isinstance(body, dict):
            raise TeexmaError("TEEXMA login returned an unexpected body")
        if body.get("info2FA") is not None:
            raise TeexmaError("TEEXMA login requires MFA for this account")
        token = body.get("token")
        if not token:
            raise TeexmaError("TEEXMA login returned no token")
        return str(token)

    def _post_login(self) -> requests.Response:
        """The login response, retrying connection errors, timeouts, 429 and 5xx."""
        url = _constants.LOGIN_URL
        for attempt in range(_constants.MAX_LOGIN_ATTEMPTS):
            last = attempt == _constants.MAX_LOGIN_ATTEMPTS - 1
            try:
                response = self._session().post(
                    url,
                    params={
                        "languageCode": "EN",
                        "returnUrl": _constants.LOGIN_RETURN_URL,
                    },
                    json=self._credentials,
                    timeout=_constants.REQUEST_TIMEOUT_SECONDS,
                )
            except (requests.ConnectionError, requests.Timeout) as error:
                if last:
                    raise TeexmaError(
                        f"TEEXMA login failed ({type(error).__name__})"
                    ) from error
                self._wait(url, attempt, type(error).__name__)
                continue
            transient = (
                response.status_code == 429 or response.status_code >= 500
            )
            if transient and not last:
                self._wait(url, attempt, f"status {response.status_code}")
                continue
            return response
        raise TeexmaError("TEEXMA login failed")  # unreachable: loop returns

    def get_list(self, url: str) -> list[dict[str, Any]]:
        """The JSON list returned by a GET endpoint without parameters."""
        body = self._get(url, [])
        if not isinstance(body, list):
            raise TeexmaError(f"Expected a JSON list from {url}")
        return body

    def list_objects(self, object_type_id: int) -> list[dict[str, Any]]:
        """All objects of one object type, including folders."""
        body = self._get(
            _constants.CHILDREN_ENDPOINT,
            [
                ("idObjectType", str(object_type_id)),
                ("isRecursive", "true"),
                ("includeFolder", "true"),
            ],
        )
        if not isinstance(body, dict) or "objects" not in body:
            raise TeexmaError("Expected objects from the children call")
        return list(body["objects"] or [])

    def list_objects_many(
        self, object_type_ids: Sequence[int]
    ) -> list[list[dict[str, Any]]]:
        """The objects of several object types, read in parallel, in order."""
        pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=_constants.MAX_PARALLEL_REQUESTS
        )
        try:
            return list(pool.map(self.list_objects, object_type_ids))
        finally:
            pool.shutdown(cancel_futures=True)

    def read_values(
        self, object_ids: Sequence[int], attribute_ids: Sequence[int]
    ) -> Iterator[dict[str, Any]]:
        """The attribute values of the objects, read in parallel chunks."""
        chunks = list(chunk_ids(object_ids, attribute_ids))
        pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=_constants.MAX_PARALLEL_REQUESTS
        )
        try:
            for data in pool.map(self._read_chunk, chunks):
                yield from data
        finally:
            pool.shutdown(cancel_futures=True)

    def _read_chunk(
        self, chunk: tuple[list[int], list[int]]
    ) -> list[dict[str, Any]]:
        """The attribute values of one chunk of object and attribute ids."""
        object_chunk, attribute_chunk = chunk
        params = [(_OBJECT_PARAM, str(i)) for i in object_chunk] + [
            (_ATTRIBUTE_PARAM, str(i)) for i in attribute_chunk
        ]
        body = self._get(_constants.VALUES_ENDPOINT, params)
        if not isinstance(body, dict) or "data" not in body:
            raise TeexmaError("Expected data from the values call")
        return list(body["data"] or [])

    def _get(self, url: str, params: list[tuple[str, str]]) -> Any:
        """The JSON body of a GET request, with re-login and retries.

        A 401 does not use a retry: MAX_RELOGINS limits re-logins instead.
        """
        with self._token_lock:
            if self._token is None:
                self.login()
        failures = 0
        while failures < _constants.MAX_RETRIES:
            token = self._token
            try:
                response = self._session().get(
                    url,
                    params=params,
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=_constants.REQUEST_TIMEOUT_SECONDS,
                )
            except (requests.ConnectionError, requests.Timeout) as error:
                failures += 1
                self._wait_unless_final(url, failures, type(error).__name__)
                continue
            if response.status_code == 401:
                self._login_again(token)
                continue
            if response.status_code == 429 or response.status_code >= 500:
                failures += 1
                self._wait_unless_final(
                    url, failures, f"status {response.status_code}"
                )
                continue
            if response.status_code != 200:
                raise TeexmaError(
                    f"GET {url} failed with status {response.status_code} "
                    f"({_error_label(response)})"
                )
            return _json(response)
        raise TeexmaError(
            f"GET {url} failed after {_constants.MAX_RETRIES} attempts"
        )

    def _login_again(self, rejected_token: Optional[str]) -> None:
        """Gets a new token after a 401, a limited number of times per run.

        Only one thread logs in. The others use the token it gets.
        """
        with self._token_lock:
            if self._token != rejected_token:
                return
            if self._relogins >= _constants.MAX_RELOGINS:
                raise TeexmaError("TEEXMA rejected new tokens; the run stops")
            self._relogins += 1
            self._logger.info("TEEXMA token expired; logging in again")
            self.login()

    def _session(self) -> requests.Session:
        """The HTTP session of the current thread.

        A requests session is not safe to share between threads.
        """
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            self._local.session = session
        return session

    def _wait_unless_final(self, url: str, failures: int, reason: str) -> None:
        """Waits after a failed GET, unless it was the last allowed attempt."""
        if failures < _constants.MAX_RETRIES:
            self._wait(url, failures - 1, reason)

    def _wait(self, url: str, attempt: int, reason: str) -> None:
        """Waits before the next attempt, longer after each failure."""
        wait = 2**attempt
        self._logger.warning("Retrying %s in %ss (%s)", url, wait, reason)
        time.sleep(wait)


def chunk_ids(
    object_ids: Sequence[int], attribute_ids: Sequence[int]
) -> Iterator[tuple[list[int], list[int]]]:
    """Pairs of object and attribute id chunks that fit in one request URL."""
    for start in range(0, len(object_ids), _constants.MAX_OBJECTS_PER_REQUEST):
        object_chunk = list(
            object_ids[start : start + _constants.MAX_OBJECTS_PER_REQUEST]
        )
        base = urllib.parse.urlencode(
            [(_OBJECT_PARAM, str(i)) for i in object_chunk]
        )
        budget = _constants.MAX_URL_LENGTH - len(
            f"{_constants.VALUES_ENDPOINT}?{base}"
        )
        attribute_chunk: list[int] = []
        used = 0
        for attribute_id in attribute_ids:
            cost = len(f"&{_ATTRIBUTE_PARAM}={attribute_id}")
            if attribute_chunk and used + cost > budget:
                yield object_chunk, attribute_chunk
                attribute_chunk, used = [], 0
            attribute_chunk.append(attribute_id)
            used += cost
        if attribute_chunk:
            yield object_chunk, attribute_chunk


def _json(response: requests.Response) -> Any:
    """The JSON body of a response, or a clear error if it is not JSON."""
    try:
        return response.json()
    except ValueError as error:
        raise TeexmaError(
            f"TEEXMA returned a body that is not JSON ({response.status_code})"
        ) from error


def _error_label(response: requests.Response) -> str:
    """The error label of a TEEXMA error body, without other content."""
    try:
        body = response.json()
    except ValueError:
        return "no JSON body"
    if not isinstance(body, dict):
        return "unexpected body"
    for key in ("ErrorLabelKey", "title"):
        if body.get(key):
            return str(body[key])
    return "no error label"
