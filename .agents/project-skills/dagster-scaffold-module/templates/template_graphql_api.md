# Archetype D - GraphQL API source

For an external GraphQL API: page through a list, put raw JSON in S3, and load it into Snowflake. Exemplars: `apac_supply_chain` (Lightsource) and `amzn_sp` (Data Kiosk).

Microsoft Graph and SharePoint are REST/OData APIs, not GraphQL. For `seko`, `vendor_email`, `dtc_pricing` or `sharepoint_export`-style sources, use Template A or C.

No component exists for GraphQL ingestion. Read the `dagster-expert` references before you change a partition, schedule, or retry default.

## Design

| Part | Why |
|------|-----|
| Daily partitions | Dagster records each loaded day. A failed day reruns alone, and a backfill is a UI action. 5 of 7 API modules do this. |
| Two assets, S3 between them | A failed load reruns without new API calls. Keys start with `env_id.path`, so dev never touches prod. |
| One S3 file per run | Overlapping runs never change a file that a load reads. A load commits only if no newer file arrived. |
| Raw JSON in a `VARIANT` column | GraphQL fields change with the query. `VARIANT` accepts all shapes; dbt flattens them downstream. |
| One transaction per day, then a count check | `DELETE` and `COPY` commit only when the row count equals the node count in S3. A bad load keeps the old rows. |
| Strict GraphQL errors | Servers send errors with HTTP 200. A retry happens only if each error is a throttle error. |
| Two retry layers | The client retries 429, 5xx and lost connections, and obeys `Retry-After`. `dagster.RetryPolicy` covers longer outages. |
| Self-renewing login | A token renews before it expires. On HTTP 401 the client renews once. |
| Loop guards | A missing or repeated cursor fails the run. `MAX_PAGES` caps the page count. |
| No secrets in errors | Errors name the operation, the HTTP status and error codes. Server message text never goes in. |
| No silent empty lists | A missing list, a non-object entry or a missing `pageInfo` fails. Only a real empty list clears rows. |
| No pointless run retries | A bad query or a refused login fails at once. Only `RetriesExhaustedError` gets a run retry. |

Do not copy these exemplar habits: `os.getenv` for secrets, retries on every GraphQL error, values in the query by string formatting, and `ON_ERROR = 'CONTINUE'`.

## Choices that the skill's questions set

| Choice | Set in |
|--------|--------|
| Login: `static_key`, or `token` with grant `password`, `client_credentials` or `refresh_token` | `AUTH_TYPE`, `TOKEN_GRANT_TYPE`, `TOKEN_FIELD_ENV_VARS` |
| Fixed headers on every request, for example `x-api-key` and `clientid` | `FIXED_HEADER_ENV_VARS` |
| Paging: Relay cursor, cursor beside the list, page number or record offset, or no pages | `iter_nodes`, `iter_cursor_items`, `iter_items`, `fetch_list` |
| Paging variable names that the query declares, for example `$limit` | `LIMIT_ARG`, `OFFSET_ARG`, `CURSOR_ARG` |
| Rate limit | `MIN_SECONDS_BETWEEN_REQUESTS` |
| Each run loads one day, or the full list | Daily mode (below), or "Variant: full snapshot" |

Remove the code of each option that the developer did not choose. Keep `_http.Timing`: both login types use it.

## File set

```
sharkninja/{{module}}/
|-- __init__.py, assets/__init__.py   # empty
|-- _constants.py
|-- _queries.py       # one query constant per dataset
|-- _http.py          # retry wait
|-- _auth.py          # static key or token login
|-- _graphql.py       # paging, retries, error checks
|-- _snowflake.py     # warehouse, DDL, transactional replace
|-- assets/{{dataset}}.py
|-- partitions/__init__.py
|-- sql/              # use_warehouse, create_table, replace_*, count_*
|-- definitions.py
```

For each extra dataset, add a query constant, an assets file, and table, stage and S3 prefix constants. Keep one client and one job.

Old run files stay in S3. Tell the user to add an S3 lifecycle rule for the prefix, for example to delete files after 30 days.

## `_constants.py`

```python
"""Constants for the {{module}} project."""

from typing import Final

import dagster
from sharkninja.common import division

DOMAIN: Final = division.DomainName("{{module}}")
GROUP_NAME: Final = str(DOMAIN)

# Snowflake. The database comes from the SNOWFLAKE_DATABASE connection.
SCHEMA_NAME: Final = "{{SCHEMA_NAME}}"
{{DATASET}}_TABLE: Final = "{{TABLE_NAME}}"
{{DATASET}}_STAGE: Final = "{{TABLE_NAME}}_STAGE"
WAREHOUSE_ENV_VAR: Final = "SNOWFLAKE_WAREHOUSE"

# S3. Each run writes its own file, so overlapping runs never change a file
# that a load reads. An S3 lifecycle rule deletes old files.
S3_PREFIX_{{DATASET}}: Final = "{{module}}/{{dataset}}"
RAW_FILE_SUFFIX: Final = ".json.gz"
NODE_COUNT_METADATA_KEY: Final = "node-count"
# The S3 folder of the full-snapshot file, in snapshot mode.
SNAPSHOT_DIR: Final = "snapshot"

# GraphQL endpoint.
GRAPHQL_URL: Final = "{{https://api.example.com/graphql}}"

# Login. AUTH_TYPE is "static_key" or "token". Values come from env vars;
# the code holds only the env var NAMES.
AUTH_TYPE: Final = "{{static_key}}"
# Headers that every request sends, as {header name: env var name}.
FIXED_HEADER_ENV_VARS: Final[dict[str, str]] = {{FIXED_HEADER_ENV_VARS}}
# "static_key": the key goes in AUTH_HEADER, after AUTH_PREFIX.
API_KEY_ENV_VAR: Final = "{{API_KEY_ENV_VAR}}"
AUTH_HEADER: Final = "{{Authorization}}"
AUTH_PREFIX: Final = "{{Bearer }}"
# "token": a form POST to TOKEN_URL returns a bearer token.
TOKEN_URL: Final = "{{https://api.example.com/oauth/token}}"
# "password", "client_credentials" or "refresh_token".
TOKEN_GRANT_TYPE: Final = "{{password}}"
# Form fields of the token request, as {field name: env var name}.
TOKEN_FIELD_ENV_VARS: Final[dict[str, str]] = {{TOKEN_FIELD_ENV_VARS}}
# Fields that a refresh_token grant sends with the refresh token.
REFRESH_FIELDS: Final = ("client_id", "client_secret")
# Used when the token response does not give `expires_in`.
# TODO({{module}}): the vendor's token lifetime, if the developer knows it.
DEFAULT_TOKEN_SECONDS: Final = 1800
# A new token is fetched this long before the old one expires.
TOKEN_EXPIRY_MARGIN_SECONDS: Final = 300

# Paging. These are names of variables that the query declares (for
# example `$limit`), not schema arguments. Relay paging uses `first` and
# `after`.
PAGE_SIZE: Final = 100  # TODO({{module}}): the API's maximum page size
LIMIT_ARG: Final = "limit"
OFFSET_ARG: Final = "offset"
CURSOR_ARG: Final = "cursor"
# True when the offset counts pages (0, 1, 2), not records.
OFFSET_IS_PAGE_INDEX: Final = False
# A cursor bug on the server must stop the run, not loop until timeout.
MAX_PAGES: Final = 10_000

# Seconds between requests, from the rate limit: 1.0 is 60 a minute.
# TODO({{module}}): set from the vendor's stated rate limit.
MIN_SECONDS_BETWEEN_REQUESTS: Final = 0.0

# Retries.
REQUEST_TIMEOUT_SECONDS: Final = 60
MAX_RETRIES: Final = 5
# A wrong Retry-After header must not hold a run for hours.
MAX_RETRY_WAIT_SECONDS: Final = 300
RETRYABLE_STATUS_CODES: Final = frozenset({429, 500, 502, 503, 504})
# GraphQL servers often send throttling as HTTP 200 with an error code.
# TODO({{module}}): the API's real throttle codes from `extensions.code`.
RETRYABLE_ERROR_CODES: Final = frozenset({"THROTTLED", "RATE_LIMITED"})
# A second layer above the in-process retries, for outages that last
# longer than MAX_RETRIES backoffs.
FETCH_RETRY_POLICY: Final = dagster.RetryPolicy(
    max_retries=3,
    delay=60,
    backoff=dagster.Backoff.EXPONENTIAL,
)

# Partitions and schedule.
PARTITION_START_DATE: Final = "{{YYYY-MM-DD}}"
# TODO({{module}}): the time zone in which the API's date filter cuts days.
TIMEZONE: Final = "{{UTC}}"
SCHEDULE_HOUR: Final = 4
SCHEDULE_MINUTE: Final = 0
# The cron schedule, in snapshot mode. Partitioned mode uses the hour
# and minute above.
SCHEDULE_CRON: Final = "0 4 * * *"
```

## `_queries.py`

Get the field names and argument names from the schema or a sample query. Do not invent them.

```python
"""GraphQL documents for the {{module}} pipeline.

Values go in as GraphQL variables, not by string formatting. Thus a value
cannot change the query.
"""

from typing import Final

{{DATASET}}_OPERATION: Final = "{{OperationName}}"
{{DATASET}}_CONNECTION_PATH: Final = ("{{connectionField}}",)

# TODO({{module}}): the real field names and date filter arguments, from the
# API's schema. Keep `$first`, `$after` and `pageInfo` as they are.
{{DATASET}}_QUERY: Final = """
query {{OperationName}}(
  $first: Int!
  $after: String
  $from: DateTime!
  $to: DateTime!
) {
  {{connectionField}}(first: $first, after: $after, {{fromArg}}: $from, {{toArg}}: $to) {
    pageInfo {
      hasNextPage
      endCursor
    }
    edges {
      node {
        id
      }
    }
  }
}
"""
```

## `_http.py`

```python
"""HTTP retry helpers for the {{module}} clients."""

import datetime
import email.utils
import time
from collections.abc import Callable
from typing import NamedTuple

import requests

from . import _constants

# Transport errors where the server gave no answer, so a retry can help.
# ChunkedEncodingError is not a ConnectionError subclass.
RETRYABLE_EXCEPTIONS: tuple[type[BaseException], ...] = (
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
    requests.exceptions.ChunkedEncodingError,
)


class RetriesExhaustedError(RuntimeError):
    """A failure that can pass, such as HTTP 503, outlasted the retries."""


class Timing(NamedTuple):
    """The clock and the sleep of the clients. Tests replace both."""

    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep


def retry_wait(retry_after: str, attempt: int) -> int:
    """Seconds to wait: Retry-After (seconds or an HTTP date) when present,
    else 2 ** attempt, at most MAX_RETRY_WAIT_SECONDS."""
    if retry_after.isdigit():
        wait = int(retry_after)
    else:
        try:
            until = email.utils.parsedate_to_datetime(retry_after)
        except (TypeError, ValueError):
            until = None
        if until is None:
            wait = 2**attempt
        else:
            if until.tzinfo is None:
                until = until.replace(tzinfo=datetime.timezone.utc)
            now = datetime.datetime.now(datetime.timezone.utc)
            wait = max(0, int((until - now).total_seconds()))
    return min(wait, _constants.MAX_RETRY_WAIT_SECONDS)
```

## `_auth.py`

```python
"""Login for the {{module}} GraphQL client.

Secrets go only into headers and form fields, never into a log or an error.
"""

import logging
from typing import Any, NamedTuple, Optional, Protocol

import requests

import dagster

from . import _constants, _http

_Logger = logging.Logger | dagster.DagsterLogManager
# A retry with a refused grant cannot help.
_REFUSED_STATUS_CODES = frozenset({400, 401})


class AuthError(RuntimeError):
    """A login failed."""


class Credentials(NamedTuple):
    """The token request's form fields and the fixed request headers."""

    fields: dict[str, str]
    fixed: dict[str, str]


class Auth(Protocol):
    """Request headers, and a way to renew them."""

    def headers(self) -> dict[str, str]:
        """The headers for the next request."""

    def renew(self) -> bool:
        """Whether new credentials can be fetched for the next request."""


def from_env(session: requests.Session, logger: _Logger) -> Auth:
    """The login that AUTH_TYPE names, with values from env vars."""
    fixed = {
        header: _required(name)
        for header, name in _constants.FIXED_HEADER_ENV_VARS.items()
    }
    if _constants.AUTH_TYPE == "static_key":
        return StaticKeyAuth(_required(_constants.API_KEY_ENV_VAR), fixed)
    fields = {
        field: _required(name)
        for field, name in _constants.TOKEN_FIELD_ENV_VARS.items()
    }
    return TokenAuth(Credentials(fields, fixed), session, logger)


class StaticKeyAuth:
    """An API key that does not expire, sent in one header."""

    def __init__(self, api_key: str, fixed: dict[str, str]) -> None:
        key_header = f"{_constants.AUTH_PREFIX}{api_key}"
        self._headers = {**fixed, _constants.AUTH_HEADER: key_header}

    def headers(self) -> dict[str, str]:
        """The fixed headers and the key header."""
        return dict(self._headers)

    def renew(self) -> bool:
        """Always false: a static key has nothing to renew."""
        return False


class TokenAuth:
    """A bearer token from TOKEN_URL, renewed before it expires. A refresh
    token from the server is used first."""

    def __init__(
        self,
        credentials: Credentials,
        session: requests.Session,
        logger: _Logger,
        timing: _http.Timing = _http.Timing(),
    ) -> None:
        self._credentials = credentials
        self._session = session
        self._logger = logger
        self._timing = timing
        self._access: Optional[str] = None
        self._refresh = credentials.fields.get("refresh_token")
        self._renew_at = 0.0

    def headers(self) -> dict[str, str]:
        """The fixed headers and a bearer token that is not about to expire."""
        if self._access is None or self._timing.clock() >= self._renew_at:
            self._log_in()
        bearer = f"Bearer {self._access}"
        return {**self._credentials.fixed, "Authorization": bearer}

    def renew(self) -> bool:
        """Drops the token, so the next request gets a new one."""
        self._access = None
        return True

    def _log_in(self) -> None:
        """Gets a token: with the refresh token first, then with the grant."""
        fields = self._credentials.fields
        body: Optional[dict[str, Any]] = None
        if self._refresh:
            form = {"grant_type": "refresh_token", "refresh_token": self._refresh}
            for key in _constants.REFRESH_FIELDS:
                if key in fields:
                    form[key] = fields[key]
            body = self._request_token(form)
        if body is None and _constants.TOKEN_GRANT_TYPE != "refresh_token":
            grant = {"grant_type": _constants.TOKEN_GRANT_TYPE, **fields}
            body = self._request_token(grant)
        token = body.get("access_token") if body else None
        if body is None or not isinstance(token, str) or not token:
            raise AuthError("The token server refused the login.")
        lifetime = str(body.get("expires_in", ""))
        seconds = (
            int(lifetime)
            if lifetime.isdigit()
            else _constants.DEFAULT_TOKEN_SECONDS
        )
        self._access = token
        # Some servers send a new refresh token only sometimes.
        self._refresh = body.get("refresh_token") or self._refresh
        # A short-lived token must not look expired as soon as it arrives.
        margin = min(_constants.TOKEN_EXPIRY_MARGIN_SECONDS, seconds // 2)
        self._renew_at = self._timing.clock() + seconds - margin

    def _request_token(self, form: dict[str, str]) -> Optional[dict[str, Any]]:
        """The token response, or None when the server refuses the grant."""
        attempt = 0
        while True:
            retry_after = ""
            try:
                response = self._session.post(
                    _constants.TOKEN_URL,
                    data=form,
                    headers=self._credentials.fixed,
                    timeout=_constants.REQUEST_TIMEOUT_SECONDS,
                )
            except _http.RETRYABLE_EXCEPTIONS as error:
                problem = type(error).__name__
            else:
                code = response.status_code
                if code in _REFUSED_STATUS_CODES:
                    return None
                if code not in _constants.RETRYABLE_STATUS_CODES:
                    return _token_body(response)
                problem = f"HTTP {code}"
                retry_after = response.headers.get("Retry-After", "")
            if attempt >= _constants.MAX_RETRIES:
                raise _http.RetriesExhaustedError(
                    f"The token request failed ({problem})."
                )
            wait = _http.retry_wait(retry_after, attempt)
            attempt += 1
            self._logger.warning(f"Token request: {problem}, retry in {wait}s")
            self._timing.sleep(wait)


def _token_body(response: requests.Response) -> dict[str, Any]:
    """The JSON object of a token response. Errors never hold the body."""
    if not response.ok:
        raise AuthError(
            f"The token request failed with HTTP {response.status_code}."
        )
    try:
        body = response.json()
    except ValueError:
        body = None
    if not isinstance(body, dict):
        raise AuthError("The token response is not a JSON object.")
    return body


def _required(env_var: str) -> str:
    """The value of an env var. The error names the variable only."""
    value = dagster.EnvVar(env_var).get_value()
    if not value:
        raise AuthError(f"{env_var} is not set.")
    return value
```

## `_graphql.py`

```python
"""{{Source}} GraphQL client. Errors never hold the URL, headers or body."""

import contextlib
import logging
import re
from collections.abc import Iterator
from typing import Any, Optional

import requests

import dagster

from . import _auth, _constants, _http

_Logger = logging.Logger | dagster.DagsterLogManager
_UNAUTHORIZED = 401
# Only codes of this shape go into an error message. Server message text
# can echo a credential, so it never does.
_SAFE_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,63}")


class GraphQLError(RuntimeError):
    """A GraphQL operation failed in a way that a retry cannot fix."""


@contextlib.contextmanager
def permanent_failures() -> Iterator[None]:
    """Makes a bad query or a refused login fail without a run retry.
    RetriesExhaustedError stays retryable."""
    try:
        yield
    except (GraphQLError, _auth.AuthError) as error:
        raise dagster.Failure(str(error), allow_retries=False) from error


class _Unauthorized(Exception):
    """The server refused the credentials of one request."""


class Client:
    """A GraphQL session for read-only queries. Mutations are not retried."""

    def __init__(
        self,
        auth: _auth.Auth,
        logger: _Logger,
        session: Optional[requests.Session] = None,
        timing: _http.Timing = _http.Timing(),
    ) -> None:
        self._auth = auth
        self._logger = logger
        self._timing = timing
        self._last_request: Optional[float] = None
        self._session = session or requests.Session()
        # No Content-Type here: the token login shares this session and posts
        # a form. Requests sets the right type for `json=` and `data=`.
        self._session.headers.update({"Accept": "application/json"})

    def iter_nodes(
        self,
        request: tuple[str, str],
        variables: dict[str, Any],
        path: tuple[str, ...],
    ) -> Iterator[dict[str, Any]]:
        """Every node of a Relay connection (`pageInfo`, `edges { node }`)."""
        after: Optional[str] = None
        seen: set[str] = set()
        for _ in range(_constants.MAX_PAGES):
            page = {**variables, "first": _constants.PAGE_SIZE, "after": after}
            block = self._block(request, page, path)
            for edge in _items(block, "edges", request):
                node = edge.get("node")
                if not isinstance(node, dict):
                    raise _malformed(request, "an edge has no node object")
                yield node
            page_info = block.get("pageInfo")
            if not isinstance(page_info, dict) or not isinstance(
                page_info.get("hasNextPage"), bool
            ):
                raise _malformed(request, "pageInfo.hasNextPage is missing")
            if not page_info["hasNextPage"]:
                return
            after = _next_cursor(page_info.get("endCursor"), seen, request)
        raise _too_many_pages(request)

    def iter_cursor_items(
        self,
        request: tuple[str, str],
        variables: dict[str, Any],
        path: tuple[str, ...],
        keys: tuple[str, str],
    ) -> Iterator[dict[str, Any]]:
        """Every item of a list with a cursor beside it. `keys` names the list
        and the cursor."""
        cursor: Optional[str] = None
        seen: set[str] = set()
        for _ in range(_constants.MAX_PAGES):
            page = {**variables, _constants.LIMIT_ARG: _constants.PAGE_SIZE}
            if cursor is not None:
                page[_constants.CURSOR_ARG] = cursor
            block = self._block(request, page, path)
            items = _items(block, keys[0], request)
            yield from items
            if keys[1] not in block:
                raise _malformed(request, f"the key {keys[1]} is missing")
            # A filtered page can be empty and still have a next page, so
            # only a null or "" cursor ends the list. Others are checked.
            if block[keys[1]] in (None, ""):
                return
            cursor = _next_cursor(block[keys[1]], seen, request)
        raise _too_many_pages(request)

    def iter_items(
        self,
        request: tuple[str, str],
        variables: dict[str, Any],
        path: tuple[str, ...],
        keys: tuple[str, Optional[str]],
    ) -> Iterator[dict[str, Any]]:
        """Every item of an offset-paged list. `keys` names the list and the
        total count (None when the API gives no total)."""
        received = 0
        for page_index in range(_constants.MAX_PAGES):
            offset = page_index if _constants.OFFSET_IS_PAGE_INDEX else received
            page = {
                **variables,
                _constants.LIMIT_ARG: _constants.PAGE_SIZE,
                _constants.OFFSET_ARG: offset,
            }
            block = self._block(request, page, path)
            items = _items(block, keys[0], request)
            yield from items
            received += len(items)
            total = block.get(keys[1]) if keys[1] else None
            if keys[1] and not isinstance(total, int):
                raise _malformed(request, f"{keys[1]} is not a number")
            if total is None:
                if len(items) < _constants.PAGE_SIZE:
                    return
            elif received >= total:
                return
            elif not items:
                raise GraphQLError(
                    f"{request[0]}: only {received} of {total} items arrived."
                )
        raise _too_many_pages(request)

    def fetch_list(
        self,
        request: tuple[str, str],
        variables: dict[str, Any],
        path: tuple[str, ...],
        items_key: str,
    ) -> list[dict[str, Any]]:
        """The items of a list that comes back in one reply, with no pages."""
        return _items(self._block(request, variables, path), items_key, request)

    def execute(
        self, request: tuple[str, str], variables: dict[str, Any]
    ) -> dict[str, Any]:
        """The `data` of one query. Retries throttling and server errors,
        renews the login once on 401, and fails on other errors."""
        operation, query = request
        payload = {
            "operationName": operation,
            "query": query,
            "variables": variables,
        }
        attempt = 0
        renewed = False
        while True:
            try:
                outcome = self._attempt(operation, payload)
            except _Unauthorized:
                if renewed or not self._auth.renew():
                    raise GraphQLError(
                        f"{operation} failed with HTTP 401."
                    ) from None
                renewed = True
                continue
            if isinstance(outcome, dict):
                return outcome
            problem, retry_after = outcome
            if attempt >= _constants.MAX_RETRIES:
                raise _http.RetriesExhaustedError(
                    f"{operation} failed after {attempt} retries ({problem})."
                )
            wait = _http.retry_wait(retry_after, attempt)
            attempt += 1
            self._logger.warning(
                f"{operation}: {problem}, retry {attempt} in {wait}s"
            )
            self._timing.sleep(wait)

    def _block(
        self,
        request: tuple[str, str],
        variables: dict[str, Any],
        path: tuple[str, ...],
    ) -> dict[str, Any]:
        """The object at `path` inside the `data` of one query."""
        current: Any = self.execute(request, variables)
        for key in path:
            current = current.get(key) if isinstance(current, dict) else None
        if not isinstance(current, dict):
            raise GraphQLError(
                f"{request[0]}: no object at data.{'.'.join(path)}."
            )
        return current

    def _attempt(
        self, operation: str, payload: dict[str, Any]
    ) -> dict[str, Any] | tuple[str, str]:
        """The `data` of one POST, or (problem, Retry-After) when a retry
        can help. Raises GraphQLError when a retry cannot help."""
        # A login can take long, so pace after it, right before the POST.
        headers = self._auth.headers()
        self._pace()
        try:
            response = self._session.post(
                _constants.GRAPHQL_URL,
                json=payload,
                headers=headers,
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
            )
        except _http.RETRYABLE_EXCEPTIONS as error:
            return type(error).__name__, ""  # The text can hold the URL.
        retry_after = response.headers.get("Retry-After", "")
        if response.status_code == _UNAUTHORIZED:
            raise _Unauthorized()
        if response.status_code in _constants.RETRYABLE_STATUS_CODES:
            return f"HTTP {response.status_code}", retry_after
        if not response.ok:
            raise GraphQLError(
                f"{operation} failed with HTTP {response.status_code}."
            )
        body = _json_object(response, operation)
        errors = body.get("errors")
        if errors:
            codes = _error_codes(errors)
            # Retry only when each error is a throttle error.
            if all(code in _constants.RETRYABLE_ERROR_CODES for code in codes):
                return f"GraphQL {', '.join(sorted(set(codes)))}", retry_after
            safe = sorted({c for c in codes if _SAFE_CODE.fullmatch(c)})
            raise GraphQLError(
                f"{operation} returned {len(codes)} GraphQL error(s), "
                f"codes: {', '.join(safe) or 'none'}."
            )
        data = body.get("data")
        if not isinstance(data, dict):
            raise GraphQLError(f"{operation} returned no data.")
        return data

    def _pace(self) -> None:
        """Keeps requests MIN_SECONDS_BETWEEN_REQUESTS apart."""
        gap = _constants.MIN_SECONDS_BETWEEN_REQUESTS
        if gap > 0 and self._last_request is not None:
            wait = self._last_request + gap - self._timing.clock()
            if wait > 0:
                self._timing.sleep(wait)
        self._last_request = self._timing.clock()


def _next_cursor(value: Any, seen: set[str], request: tuple[str, str]) -> str:
    """The next cursor. A missing or repeated cursor fails, so paging
    cannot loop."""
    if not isinstance(value, str) or not value or value in seen:
        raise GraphQLError(f"{request[0]}: missing or repeated cursor.")
    seen.add(value)
    return value


def _too_many_pages(request: tuple[str, str]) -> GraphQLError:
    """The error for a list with more than MAX_PAGES pages."""
    return GraphQLError(
        f"{request[0]} has more than {_constants.MAX_PAGES} pages."
    )


def _json_object(
    response: requests.Response, operation: str
) -> dict[str, Any]:
    """The response body as a JSON object."""
    try:
        body = response.json()
    except ValueError:
        body = None
    if not isinstance(body, dict):
        raise GraphQLError(f"{operation} returned a body that is not a JSON object.")
    return body


def _error_codes(errors: Any) -> list[str]:
    """The `extensions.code` of each error, or "" for an error with none."""
    if not isinstance(errors, list):
        return [""]
    codes = []
    for error in errors:
        extensions = error.get("extensions") if isinstance(error, dict) else None
        code = extensions.get("code") if isinstance(extensions, dict) else None
        codes.append(code if isinstance(code, str) else "")
    return codes


def _items(
    block: dict[str, Any], key: str, request: tuple[str, str]
) -> list[dict[str, Any]]:
    """The list at `key`. A missing list or a non-object entry fails, so a
    bad reply cannot clear the table as if it were an empty list."""
    value = block.get(key)
    if not isinstance(value, list):
        raise _malformed(request, f"{key} is not a list")
    if not all(isinstance(item, dict) for item in value):
        raise _malformed(request, f"{key} has an entry that is not an object")
    return value


def _malformed(request: tuple[str, str], problem: str) -> GraphQLError:
    """The error for a reply that does not have the expected shape."""
    return GraphQLError(f"{request[0]}: the reply is malformed: {problem}.")
```

## `_snowflake.py`

`copy_into_table_loaded_time()` in `common.snowflake` accepts only unpartitioned data, so this subclasses `BaseClient` as `claude_analytics` does.

```python
"""Snowflake helpers for the {{module}} pipeline."""

import logging
import pathlib
from collections.abc import Callable
from typing import Any, NamedTuple, Optional, cast

from snowflake.connector.connection import SnowflakeConnection

import dagster
from sharkninja.common import snowflake as sn_snowflake

from . import _constants

_SQL_DIR_NAME = "sql"


class Source(NamedTuple):
    """One raw file to load: its stage path, its node count, and a check
    that no newer raw file arrived."""

    file_path: str
    node_count: int
    is_newest: Callable[[], bool]


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for the {{module}} pipeline."""

    def __init__(
        self,
        logger: logging.Logger | dagster.DagsterLogManager,
        connection: SnowflakeConnection,
    ) -> None:
        super().__init__(logger, connection)

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME

    def use_warehouse(self) -> None:
        """Selects the warehouse that the warehouse env var names."""
        warehouse = dagster.EnvVar(_constants.WAREHOUSE_ENV_VAR).get_value()
        if not warehouse:
            raise ValueError(f"{_constants.WAREHOUSE_ENV_VAR} is not set.")
        self.execute_domain_script("use_warehouse", {"warehouse": warehouse})

    def create_table(self, table_name: str) -> None:
        """Creates the raw table if it does not exist."""
        self.execute_domain_script("create_table", {"table_name": table_name})

    def replace_partition(
        self, target: tuple[str, str], report_date: str, source: Source
    ) -> Optional[int]:
        """Replaces one day's rows and returns the row count, or None when a
        newer file arrived. A wrong count rolls back; the old rows stay."""
        mapping = {
            "table_name": target[0],
            "stage_name": target[1],
            "report_date": report_date,
            "file_path": source.file_path,
        }
        scripts = ("replace_partition", "count_partition")
        return self._replace(scripts, mapping, source)

    def replace_snapshot(
        self, target: tuple[str, str], source: Source
    ) -> Optional[int]:
        """Replaces all rows with the snapshot and returns the row count, or
        None when a newer file arrived. A wrong count rolls back."""
        mapping = {
            "table_name": target[0],
            "stage_name": target[1],
            "file_path": source.file_path,
        }
        return self._replace(("replace_snapshot", "count_all"), mapping, source)

    def _replace(
        self, scripts: tuple[str, str], mapping: dict[str, str], source: Source
    ) -> Optional[int]:
        """Runs a replace script, then commits only if the count matches and
        the file is still the newest."""
        replace_script, count_script = scripts
        try:
            self.execute_domain_script(replace_script, mapping)
            loaded = _first_int(self.execute_domain_script(count_script, mapping))
            if loaded != source.node_count:
                raise dagster.Failure(
                    f"{mapping['table_name']} has {loaded} rows; the S3 file "
                    f"has {source.node_count}. The load rolled back."
                )
            # The DELETE above holds the table lock until commit, so a newer
            # load cannot commit between this check and the commit below.
            if not source.is_newest():
                self._connection.rollback()
                return None
        except BaseException:
            self._connection.rollback()
            raise
        self._connection.commit()
        return loaded


def _first_int(rows: list[Any]) -> int:
    """The first column of the last row, as an int. Rows are dicts or
    tuples, depending on the cursor class."""
    if not rows:
        raise dagster.Failure("The row count query returned no rows.")
    row = rows[-1]
    value = next(iter(row.values())) if isinstance(row, dict) else row[0]
    return int(cast(int, value))
```

## `sql/`

`replace_partition.sql` and `replace_snapshot.sql` leave the transaction open. `Client._replace` commits it or rolls it back.

```sql
-- sqlfluff:templater:python:context:warehouse: DUMMY_WAREHOUSE

USE WAREHOUSE {warehouse};
```

```sql
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

CREATE TABLE IF NOT EXISTS {table_name} (
    raw VARIANT NOT NULL,
    _report_date DATE NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
```

```sql
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:report_date: 2024-01-01
-- sqlfluff:templater:python:context:file_path: 2024-01-01/run.json.gz

BEGIN TRANSACTION;

DELETE FROM {table_name}
WHERE _report_date = '{report_date}'::DATE;

COPY INTO {table_name} (raw, _report_date, _loaded_at)
FROM (
    SELECT
        $1 AS raw,
        '{report_date}'::DATE AS _report_date,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{file_path}
)
FILE_FORMAT = (TYPE = 'JSON' COMPRESSION = 'GZIP')
FORCE = TRUE
ON_ERROR = 'ABORT_STATEMENT';
```

```sql
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:report_date: 2024-01-01

SELECT COUNT(*) AS row_count
FROM {table_name}
WHERE _report_date = '{report_date}'::DATE;
```

```sql
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:file_path: snapshot/run.json.gz

BEGIN TRANSACTION;

DELETE FROM {table_name};

COPY INTO {table_name} (raw, _report_date, _loaded_at)
FROM (
    SELECT
        $1 AS raw,
        CURRENT_DATE() AS _report_date,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{file_path}
)
FILE_FORMAT = (TYPE = 'JSON' COMPRESSION = 'GZIP')
FORCE = TRUE
ON_ERROR = 'ABORT_STATEMENT';
```

```sql
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

SELECT COUNT(*) AS row_count
FROM {table_name};
```

## `partitions/__init__.py`

```python
"""Partition definitions for the {{module}} pipeline."""

import dagster

from .. import _constants

daily_partitions_def = dagster.DailyPartitionsDefinition(
    start_date=_constants.PARTITION_START_DATE,
    timezone=_constants.TIMEZONE,
    # TODO({{module}}): a negative offset if the API's data for a day
    # settles late (claude_analytics uses -3).
    end_offset=0,
)
```

## `assets/{{dataset}}.py`

```python
"""Dagster assets for the {{module}} {{dataset}} pipeline."""

import datetime
import gzip
import json
import tempfile
from collections.abc import Iterable
from typing import IO, Any, NamedTuple, cast

import requests
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import env_id

from .. import _auth, _constants, _graphql, _queries, _snowflake
from ..partitions import daily_partitions_def


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=daily_partitions_def,
    compute_kind=common_constants.S3,
    retry_policy=_constants.FETCH_RETRY_POLICY,
)
def {{module}}_{{dataset}}_raw(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
) -> dagster.MaterializeResult:
    """{{Source}} {{dataset}} nodes for one day, as gzipped JSON lines in S3."""
    window = context.partition_time_window
    fetched_at = datetime.datetime.now(datetime.timezone.utc)
    with _graphql.permanent_failures():
        session = requests.Session()
        client = _graphql.Client(
            _auth.from_env(session, context.log), context.log, session
        )
        # Other paging types: iter_cursor_items, iter_items or fetch_list.
        nodes = client.iter_nodes(
            (_queries.{{DATASET}}_OPERATION, _queries.{{DATASET}}_QUERY),
            {"from": window.start.isoformat(), "to": window.end.isoformat()},
            _queries.{{DATASET}}_CONNECTION_PATH,
        )
        bucket = _bucket()
        key = s3_key(context.partition_key, fetched_at, context.run_id)
        count = upload_json_lines(nodes, new_s3_resource, bucket, key)
    context.log.info(f"Wrote {count} nodes to s3://{bucket}/{key}")
    return dagster.MaterializeResult(
        metadata={"node_count": count, "s3_key": key}
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=daily_partitions_def,
    compute_kind=common_constants.SNOWFLAKE,
    deps=[{{module}}_{{dataset}}_raw],
)
def {{module}}_{{dataset}}(
    context: dagster.AssetExecutionContext,
    snowflake: SnowflakeResource,
    new_s3_resource: s3.S3Resource,
) -> dagster.MaterializeResult:
    """{{Source}} {{dataset}} nodes in Snowflake, one VARIANT row per node, per day."""
    report_date = context.partition_key
    bucket = _bucket()
    folder = s3_folder(report_date)
    raw = newest_raw_file(new_s3_resource, bucket, folder)
    source = _snowflake.Source(
        raw.key.removeprefix(f"{s3_prefix()}/"),
        raw.node_count,
        lambda: newest_raw_file(new_s3_resource, bucket, folder).key == raw.key,
    )
    with snowflake.get_connection() as connection:
        client = _snowflake.Client(context.log, connection)
        client.use_warehouse()
        client.create_and_set_schema()
        client.create_table(_constants.{{DATASET}}_TABLE)
        client.create_stage_from_resource(
            new_s3_resource,
            bucket,
            s3_prefix(),
            _constants.{{DATASET}}_STAGE,
        )
        loaded = client.replace_partition(
            (_constants.{{DATASET}}_TABLE, _constants.{{DATASET}}_STAGE),
            report_date,
            source,
        )
    if loaded is None:
        context.log.info(f"Skipped {raw.key}: a newer run's file will load")
        return dagster.MaterializeResult(metadata={"skipped": True})
    context.log.info(
        f"Loaded {loaded} rows into {_constants.SCHEMA_NAME}."
        f"{_constants.{{DATASET}}_TABLE} for {report_date}"
    )
    return dagster.MaterializeResult(metadata={"row_count": loaded})


def s3_prefix() -> str:
    """The data set's S3 prefix, after the environment folder.

    `env_id.path` is `prod`, `stg` or `dev/<user>`, so dev runs never touch
    production files.
    """
    return f"{env_id.path.as_posix()}/{_constants.S3_PREFIX_{{DATASET}}}"


def s3_folder(report_date: str) -> str:
    """The S3 folder of one day's raw files."""
    return f"{s3_prefix()}/{report_date}"


def s3_key(
    report_date: str, fetched_at: datetime.datetime, run_id: str
) -> str:
    """The S3 key of one run's raw file for one day."""
    return f"{s3_folder(report_date)}/{file_name(fetched_at, run_id)}"


def file_name(fetched_at: datetime.datetime, run_id: str) -> str:
    """A raw file name that sorts by fetch time. The run ID makes it unique.

    S3 `LastModified` has 1-second resolution, so it cannot order the files.
    """
    version = fetched_at.astimezone(datetime.timezone.utc)
    return (
        f"{version:%Y%m%dT%H%M%S%fZ}_{run_id}{_constants.RAW_FILE_SUFFIX}"
    )


class RawFile(NamedTuple):
    """The newest raw file in a folder, and its node count."""

    key: str
    node_count: int


def newest_raw_file(
    s3_resource: s3.S3Resource, bucket: str, folder: str
) -> RawFile:
    """The raw file in `folder` with the highest key, which is the newest fetch.

    A raw file never changes after its upload, so its count and data match.
    """
    client = s3_resource.get_client()
    pages = client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=f"{folder}/"
    )
    objects = [obj for page in pages for obj in page.get("Contents", [])]
    if not objects:
        raise dagster.Failure(f"No raw file in s3://{bucket}/{folder}/.")
    newest = max(obj["Key"] for obj in objects)
    head = client.head_object(Bucket=bucket, Key=newest)
    count = int(head["Metadata"][_constants.NODE_COUNT_METADATA_KEY])
    return RawFile(newest, count)


def upload_json_lines(
    nodes: Iterable[dict[str, Any]],
    s3_resource: s3.S3Resource,
    bucket: str,
    key: str,
) -> int:
    """Uploads nodes as gzipped JSON lines and returns the node count.

    An empty result still gets a file, so the load step clears old rows.
    """
    with tempfile.TemporaryFile() as spool:
        count = write_json_lines(nodes, spool)
        spool.seek(0)
        s3_resource.get_client().upload_fileobj(
            spool,
            bucket,
            key,
            ExtraArgs={
                "Metadata": {_constants.NODE_COUNT_METADATA_KEY: str(count)}
            },
        )
    return count


def write_json_lines(nodes: Iterable[dict[str, Any]], spool: IO[bytes]) -> int:
    """Writes nodes as gzipped JSON lines and returns the node count.

    Nodes stream to the file, so a large day does not fill memory.
    """
    count = 0
    with gzip.GzipFile(fileobj=spool, mode="wb", mtime=0) as output:
        for node in nodes:
            output.write(json.dumps(node, separators=(",", ":")).encode())
            output.write(b"\n")
            count += 1
    return count


def _bucket() -> str:
    """The S3 bucket that DAGSTER_AWS_BUCKET names."""
    bucket = dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value()
    if not bucket:
        raise ValueError("DAGSTER_AWS_BUCKET is not set.")
    return cast(str, bucket)
```

## `definitions.py`

```python
"""Dagster definitions for the {{module}} project."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import {{dataset}}

_all_assets = utils.AssetLoader(_constants.DOMAIN).load({{dataset}})

_ingest_job = utils.define_asset_job(_constants.DOMAIN, "ingest", _all_assets)

_ingest_schedule = dagster.build_schedule_from_partitioned_job(
    name=f"{_constants.DOMAIN}_ingest_schedule",
    job=_ingest_job,
    hour_of_day=_constants.SCHEDULE_HOUR,
    minute_of_hour=_constants.SCHEDULE_MINUTE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    assets=[*_all_assets],
    jobs=[_ingest_job],
    schedules=[_ingest_schedule],
)
```

## Variant: full snapshot

Use it when each run must load the full list (for example a user list), or when the API has no date filter and the list is small. Change these parts:

- Remove `partitions/`, the `daily_partitions_def` import, and `partitions_def` from both assets.
- In the raw asset, remove `context.partition_time_window` and the date variables. Pass `{}` as the variables.
- In the load asset, remove `context.partition_key` and `report_date`.
- `s3_folder()` takes no argument and returns `f"{s3_prefix()}/{_constants.SNAPSHOT_DIR}"`.
- `s3_key(fetched_at, run_id)` returns `f"{s3_folder()}/{file_name(fetched_at, run_id)}"`.
- The raw asset calls `s3_key(fetched_at, context.run_id)`. The load asset calls `newest_raw_file(..., s3_folder())`.
- The load asset calls `client.replace_snapshot((table, stage), source)`, with `source` built as in daily mode.
- In `definitions.py`, use `dagster.ScheduleDefinition(cron_schedule=_constants.SCHEDULE_CRON, execution_timezone=_constants.TIMEZONE, ...)`.
- Remove `replace_partition`, its two SQL files, and the partition constants.

## Variant: async (submit, poll, download)

Use it when the API returns a job ID, as Data Kiosk does. In the raw asset, replace the list call with three client methods:

- `submit`: runs the job mutation and returns the job ID. Do not retry it after a timeout without an idempotency key.
- Remove `retry_policy` from the raw asset. A run retry would run `submit` again and start a second job.
- `wait_for_document`: polls every `POLL_SECONDS`. It must fail after `MAX_POLL_SECONDS` and on a failed status.
- `download`: streams the document to the spool file. Do not log the URL; it is pre-signed.

The template does not read streamed results (subscriptions). If the API only streams, tell the user.

## Variant: no date filter, large list (watermark plus MERGE)

Ask the user first: this has no per-day backfill. Keep the newest `updatedAt` in a one-row state table, query after it minus a lookback, and `MERGE` on `id`. Move the watermark in the same transaction. Example: `upsert_cbom_parent_states` in `apac_supply_chain/resources/lightsource_snowflake.py`.

## Notes

- **Tests:** step 3b writes them. Cover paging and loop guards, retries, the 401 renewal, the rollback on a count mismatch, and no secrets in errors.
- **Update-time filters:** a record that changes on two days is in both partitions. Tell the user to keep the latest row per `id` downstream.
- **Queries only:** do not use this client for mutations that write to the source. That is an outbound sync.
- **Acting as other users:** do not scaffold it. A batch job must not act in a person's name without the data owner's approval.
- **Duplicate code:** if `invoke analyze-duplicate-code` flags `retry_wait`, do not edit `common`. Suggest a shared helper in a separate PR.
