"""Walmart Cloud Feeds client for the Delta Sharing protocol.

File URLs are pre-signed. Do not log them or put them in an error message.
"""

import base64
import dataclasses
import datetime
import email.utils
import json
import logging
import pathlib
import threading
import time
import urllib.parse
from typing import Any, Callable, NamedTuple, Optional

import requests

import dagster

from . import _constants, _schema

_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, *range(500, 600)})
_PROFILE_FIELDS = ("endpoint", "tokenEndpoint", "clientId", "clientSecret")
_Logger = logging.Logger | dagster.DagsterLogManager


@dataclasses.dataclass(frozen=True)
class Profile:
    """The Delta Sharing profile Walmart issued. The secret is not in repr."""

    endpoint: str
    token_endpoint: str
    client_id: str
    client_secret: str = dataclasses.field(repr=False)

    @classmethod
    def from_json(
        cls, text: str, name: str = _constants.PROFILE_ENV_VAR
    ) -> "Profile":
        """A profile from Walmart's JSON. Errors never echo the secret.

        ``name`` is the environment variable that held the text.
        """
        try:
            raw = json.loads(text)
        except json.JSONDecodeError:
            raise ValueError(f"{name} is not valid JSON.") from None
        if not isinstance(raw, dict):
            raise ValueError(f"{name} must be a JSON object.")
        expected = {
            "shareCredentialsVersion": _constants.PROFILE_VERSION,
            "type": _constants.PROFILE_TYPE,
        }
        for key, value in expected.items():
            if raw.get(key) != value:
                raise ValueError(f"{name} must have {key} {value!r}.")
        missing = [
            key
            for key in _PROFILE_FIELDS
            if not isinstance(raw.get(key), str) or not raw[key].strip()
        ]
        if missing:
            raise ValueError(f"{name} is missing {', '.join(missing)}.")
        endpoint, token_endpoint, client_id, secret = (
            raw[key].strip() for key in _PROFILE_FIELDS
        )
        return cls(endpoint.rstrip("/"), token_endpoint, client_id, secret)


@dataclasses.dataclass(frozen=True)
class SharedFile:
    """One Parquet file from a table query. The URL is not in repr."""

    id: str
    url: str = dataclasses.field(repr=False)
    size: int
    partition_values: dict[str, Optional[str]] = dataclasses.field(
        default_factory=dict
    )
    # Epoch seconds when the URL expires, if Walmart states it.
    expires_at: Optional[float] = None


class AccessToken(NamedTuple):
    """A bearer token and its lifetime in seconds, if the server states it."""

    value: str
    expires_in: Optional[int]


@dataclasses.dataclass(frozen=True)
class TableSnapshot:
    """A table's files, partition column types and columns at one version."""

    version: int
    files: tuple[SharedFile, ...]
    partition_types: dict[str, str] = dataclasses.field(default_factory=dict)
    columns: tuple[_schema.Column, ...] = ()


def load_profile(env_var: str = _constants.PROFILE_ENV_VAR) -> Profile:
    """The profile from the environment variable ``env_var``, validated."""
    text = dagster.EnvVar(env_var).get_value()
    if not text:
        raise ValueError(
            f"{env_var} is not set. Locally, put the profile JSON on one line "
            f"in .env. In a deployment, set it in the Dagster Cloud "
            f"environment variables."
        )
    return Profile.from_json(text, env_var)


class Client:
    """A Delta Sharing session. It renews its token before expiry."""

    def __init__(
        self,
        profile: Profile,
        logger: _Logger,
        session: Optional[requests.Session] = None,
    ) -> None:
        self._profile = profile
        self._logger = logger
        self._session = session or requests.Session()
        # Requests does not promise that a Session is thread safe. Each
        # download thread uses its own session, unless the caller gives one.
        self._given_session = session is not None
        self._thread_sessions = threading.local()
        self._token: Optional[AccessToken] = None
        self._token_renew_at = 0.0

    def locate(self) -> tuple[str, str]:
        """The one share and the one schema that the profile can read."""
        share = _only(self._list_names("/shares"), "share")
        schemas = self._list_names(f"/shares/{_quote(share)}/schemas")
        return share, _only(schemas, f"schema in share {share}")

    def query_table(
        self, share: str, schema: str, table: str
    ) -> TableSnapshot:
        """The table's current version and its files."""
        label = f"query {share}.{schema}.{table}"
        response = self._query((share, schema, table), {}, label)
        snapshot = _parse_query_response(response, label)
        self._logger.info(
            f"{share}.{schema}.{table} is at version {snapshot.version} "
            f"with {len(snapshot.files)} file(s)"
        )
        return snapshot

    def query_version(
        self, location: tuple[str, str, str], version: int
    ) -> TableSnapshot:
        """The files of one table version, with new download links."""
        name = ".".join(location)
        label = f"query {name} at version {version}"
        response = self._query(location, {"version": version}, label)
        snapshot = _parse_query_response(response, label)
        self._logger.info(
            f"Renewed the links of {len(snapshot.files)} file(s) of {name}"
        )
        return snapshot

    def changed_values(
        self,
        location: tuple[str, str, str],
        versions: tuple[int, int],
        column: str,
    ) -> set[str]:
        """The ``column`` values of files added or removed in a version range.

        The range ends at the snapshot version, so changes and files agree.
        """
        name = ".".join(location)
        response = self._query(
            location,
            {"startingVersion": versions[0], "endingVersion": versions[1]},
            f"changes of {name}",
        )
        values = _changed_values(response, column)
        self._logger.info(
            f"{name} changed {len(values)} {column} value(s) in versions "
            f"{versions[0]} to {versions[1]}"
        )
        return values

    def download(
        self, shared_file: SharedFile, destination: pathlib.Path
    ) -> int:
        """The bytes written. A dropped transfer restarts the file."""
        label = f"download of file {shared_file.id}"
        for attempt in range(_constants.MAX_RETRIES + 1):
            response = _send(
                self._download_session(),
                ("GET", shared_file.url, label),
                self._logger,
                stream=True,
            )
            written = 0
            with response:
                _raise_for_status(response, label)
                try:
                    with destination.open("wb") as output:
                        for chunk in response.iter_content(
                            chunk_size=_constants.DOWNLOAD_CHUNK_BYTES
                        ):
                            output.write(chunk)
                            written += len(chunk)
                    break
                except requests.RequestException as error:
                    # The error text can hold the pre-signed URL.
                    problem = type(error).__name__
                    if attempt == _constants.MAX_RETRIES:
                        raise RuntimeError(
                            f"{label} stopped during the transfer ({problem})."
                        ) from None
                    self._logger.warning(f"{label}: {problem}, restart")
            time.sleep(min(2**attempt, _constants.MAX_RETRY_WAIT_SECONDS))
        if written != shared_file.size:
            raise RuntimeError(
                f"File {shared_file.id} downloaded {written} bytes; the query "
                f"reported {shared_file.size}."
            )
        return written

    def _query(
        self, location: tuple[str, str, str], body: dict[str, Any], label: str
    ) -> requests.Response:
        """A table query response, with the capabilities Walmart requires."""
        share, schema, table = (_quote(part) for part in location)
        return self._call(
            ("POST", f"/shares/{share}/schemas/{schema}/tables/{table}/query"),
            label,
            json=body,
            headers={
                _constants.CAPABILITIES_HEADER: _constants.CAPABILITIES_VALUE
            },
        )

    def _list_names(self, path: str) -> list[str]:
        """Every item name at a list endpoint, across all pages."""
        names: list[str] = []
        params: dict[str, Any] = {"maxResults": _constants.LIST_PAGE_SIZE}
        while True:
            label = f"list {path}"
            body = _json_body(
                self._call(("GET", path), label, params=dict(params)), label
            )
            names.extend(
                str(item["name"])
                for item in body.get("items", [])
                if isinstance(item, dict) and "name" in item
            )
            if not body.get("nextPageToken"):
                return names
            params["pageToken"] = body["nextPageToken"]

    def _call(
        self, request: tuple[str, str], label: str, **kwargs: Any
    ) -> requests.Response:
        """A sharing-server response for (method, path). A failed call raises."""
        method, path = request
        response = _send(
            self._session,
            (method, f"{self._profile.endpoint}{path}", label),
            self._logger,
            token=self._access_token,
            **kwargs,
        )
        _raise_for_status(response, label)
        return response

    def _download_session(self) -> requests.Session:
        """The given session, or this thread's own session."""
        if self._given_session:
            return self._session
        if getattr(self._thread_sessions, "session", None) is None:
            self._thread_sessions.session = requests.Session()
        return self._thread_sessions.session

    def _access_token(self) -> str:
        """The bearer token. A new one replaces it shortly before expiry."""
        if self._token is None or time.monotonic() >= self._token_renew_at:
            self._token = request_token(
                self._profile, self._session, self._logger
            )
            lifetime = self._token.expires_in
            if lifetime is None:
                lifetime = _constants.DEFAULT_TOKEN_SECONDS
            self._token_renew_at = (
                time.monotonic() + lifetime - _constants.EXPIRY_MARGIN_SECONDS
            )
        return self._token.value


class FileLinks:
    """The download links of one table version's files.

    Walmart's links expire after an hour, so a long run asks for new ones.
    """

    def __init__(
        self,
        client: Client,
        location: tuple[str, str, str],
        snapshot: TableSnapshot,
    ) -> None:
        self._client = client
        self._location = location
        self._version = snapshot.version
        self._files = {each.id: each for each in snapshot.files}
        self._lock = threading.Lock()

    def download(
        self, shared_file: SharedFile, destination: pathlib.Path
    ) -> int:
        """The bytes written.

        A download that outlasts its link runs once more, with a new link.
        """
        current = self._current(shared_file.id)
        try:
            return self._client.download(current, destination)
        except RuntimeError:
            if not _expires_soon(current):
                raise
        # Retry waits inside the download can outlast the link.
        return self._client.download(
            self._current(shared_file.id), destination
        )

    def _current(self, file_id: str) -> SharedFile:
        """The file, with new links for all files if its link expires soon."""
        with self._lock:
            if _expires_soon(self._files[file_id]):
                self._renew()
            return self._files[file_id]

    def _renew(self) -> None:
        """New links for the same files, from the same table version."""
        snapshot = self._client.query_version(self._location, self._version)
        renewed = {each.id: each for each in snapshot.files}
        if snapshot.version != self._version or set(self._files) - set(
            renewed
        ):
            raise RuntimeError(
                f"{'.'.join(self._location)} version {self._version} now "
                f"lists other files. The load stops, so it does not mix "
                f"versions."
            )
        self._files = {file_id: renewed[file_id] for file_id in self._files}


def request_token(
    profile: Profile, session: requests.Session, logger: _Logger
) -> AccessToken:
    """An access token from the client-credentials grant."""
    credentials = base64.b64encode(
        f"{profile.client_id}:{profile.client_secret}".encode("utf-8")
    ).decode("utf-8")
    label = "token request"
    response = _send(
        session,
        ("POST", profile.token_endpoint, label),
        logger,
        headers={
            "Authorization": f"Basic {credentials}",
            "Accept": "application/json",
        },
        data={"grant_type": "client_credentials"},
    )
    _raise_for_status(response, label)
    body = _json_body(response, label)
    token = body.get("access_token")
    if not isinstance(token, str) or not token:
        raise RuntimeError("The token response has no access_token.")
    lifetime = str(body.get("expires_in", ""))
    logger.info("Obtained a Walmart Cloud Feeds access token")
    return AccessToken(token, int(lifetime) if lifetime.isdigit() else None)


def _send(
    session: requests.Session,
    request: tuple[str, str, str],
    logger: _Logger,
    token: Optional[Callable[[], str]] = None,
    **kwargs: Any,
) -> requests.Response:
    """A response, after retrying HTTP 429, 5xx and connection errors.

    Messages name the label, never the URL. The URL can be pre-signed.
    """
    method, url, label = request
    attempt = 0
    while True:
        response: Optional[requests.Response] = None
        if token is not None:
            # Retry waits can outlast a token, so each attempt asks again.
            kwargs["headers"] = {
                **kwargs.get("headers", {}),
                "Authorization": f"Bearer {token()}",
            }
        try:
            response = session.request(
                method,
                url,
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
                **kwargs,
            )
            problem = f"HTTP {response.status_code}"
        except requests.RequestException as error:
            # The error text can hold the URL. The message keeps its type only.
            problem = type(error).__name__
        if response is not None and (
            response.status_code not in _RETRYABLE_STATUS_CODES
            or attempt >= _constants.MAX_RETRIES
        ):
            return response
        if attempt >= _constants.MAX_RETRIES:
            raise RuntimeError(f"{label} failed with {problem}.")
        retry_after = ""
        if response is not None:
            retry_after = response.headers.get("Retry-After", "")
            response.close()
        wait = min(
            _retry_wait(retry_after, attempt),
            _constants.MAX_RETRY_WAIT_SECONDS,
        )
        attempt += 1
        logger.warning(
            f"{label}: {problem}, retry {attempt} of "
            f"{_constants.MAX_RETRIES} in {wait}s"
        )
        time.sleep(wait)


def _retry_wait(retry_after: str, attempt: int) -> int:
    """The seconds that Retry-After asks for, or 2 ** attempt without it.

    Retry-After is a number of seconds or an HTTP date.
    """
    if retry_after.isdigit():
        return int(retry_after)
    try:
        until = email.utils.parsedate_to_datetime(retry_after)
    except (TypeError, ValueError):
        return 2**attempt
    if until.tzinfo is None:
        until = until.replace(tzinfo=datetime.timezone.utc)
    now = datetime.datetime.now(datetime.timezone.utc)
    return max(0, int((until - now).total_seconds()))


def _raise_for_status(response: requests.Response, label: str) -> None:
    """An error with the label and the HTTP status of a failed response.

    The error has no body text. A body can echo a credential or a URL.
    """
    if not response.ok:
        raise RuntimeError(f"{label} failed with HTTP {response.status_code}")


def _json_body(response: requests.Response, label: str) -> dict[str, Any]:
    """The response's JSON object, or an error naming ``label``."""
    try:
        body = response.json()
    except ValueError:
        raise RuntimeError(
            f"{label} returned a body that is not JSON."
        ) from None
    if not isinstance(body, dict):
        raise RuntimeError(f"{label} returned JSON that is not an object.")
    return body


def _parse_query_response(
    response: requests.Response, label: str
) -> TableSnapshot:
    """The snapshot in a query response. An unknown action raises."""
    version = response.headers.get(_constants.TABLE_VERSION_HEADER, "")
    if not version.isdigit():
        raise RuntimeError(
            f"{label} returned no {_constants.TABLE_VERSION_HEADER} header."
        )
    columns: tuple[_schema.Column, ...] = ()
    partition_types: dict[str, str] = {}
    files: list[SharedFile] = []
    for line in filter(str.strip, response.text.splitlines()):
        action = json.loads(line)
        if "file" in action:
            files.append(_shared_file(action["file"], label))
        elif "metaData" in action:
            columns, partition_types = _table_schema(action["metaData"], label)
        elif "protocol" not in action:
            raise RuntimeError(
                f"{label} returned an unexpected action {sorted(action)}."
            )
    return TableSnapshot(int(version), tuple(files), partition_types, columns)


def _changed_values(response: requests.Response, column: str) -> set[str]:
    """The ``column`` partition values of every add and remove action."""
    values: set[str] = set()
    for line in filter(str.strip, response.text.splitlines()):
        parsed = json.loads(line)
        if "file" not in parsed:
            continue
        action = parsed["file"].get("deltaSingleAction", {})
        if len(action) != 1 or not set(action) & {"add", "remove"}:
            raise RuntimeError(
                f"A change has the actions {sorted(action)}. The load reads "
                f"one add or one remove."
            )
        for kind in action:
            value = action[kind].get("partitionValues", {}).get(column)
            if value is None:
                raise RuntimeError(
                    f"A changed file has no {column} value. The load cannot "
                    f"replace rows without a value."
                )
            values.add(str(value))
    return values


def _shared_file(file_: dict[str, Any], label: str) -> SharedFile:
    """One file from a ``file`` action.

    A deletion vector leaves deleted rows in the raw file, so the load stops.
    """
    single_action = file_.get("deltaSingleAction", {})
    add = single_action.get("add")
    if add is None:
        raise RuntimeError(
            f"{label} returned a file action {sorted(single_action)}; "
            f"expected add."
        )
    if add.get("deletionVector"):
        raise RuntimeError(
            f"{label}: file {file_['id']} has a deletion vector. The load "
            f"stops, because the raw file still holds the deleted rows."
        )
    expiration = file_.get("expirationTimestamp")
    return SharedFile(
        id=str(file_["id"]),
        url=str(file_.get("url") or add["path"]),
        size=int(add["size"]),
        partition_values=dict(add.get("partitionValues") or {}),
        expires_at=None if expiration is None else int(expiration) / 1000,
    )


def _expires_soon(shared_file: SharedFile) -> bool:
    """Whether the file's link expires within the safety margin."""
    return (
        shared_file.expires_at is not None
        and shared_file.expires_at - time.time()
        < _constants.EXPIRY_MARGIN_SECONDS
    )


def _table_schema(
    metadata: dict[str, Any], label: str
) -> tuple[tuple[_schema.Column, ...], dict[str, str]]:
    """The columns and partition column types from a ``metaData`` action.

    The load reads file columns by table column name.
    """
    delta = metadata.get("deltaMetadata", {})
    mode = delta.get("configuration", {}).get("delta.columnMapping.mode")
    fields = json.loads(delta.get("schemaString", "{}")).get("fields", [])
    if mode not in (None, "none"):
        _check_file_names(fields, mode, label)
    columns = tuple(
        _schema.Column(
            str(field["name"]),
            field["type"] if isinstance(field["type"], str) else "complex",
        )
        for field in fields
    )
    types = {column.name: column.delta_type for column in columns}
    return columns, {
        column: types[column] for column in delta.get("partitionColumns", [])
    }


def _check_file_names(
    fields: list[dict[str, Any]], mode: str, label: str
) -> None:
    """An error unless each file column has its table column name.

    Column mapping lets Walmart rename a column without a file rewrite.
    """
    if mode != "name":
        raise RuntimeError(
            f"{label} uses column mapping mode {mode!r}, which this module "
            f"does not read."
        )
    renamed = _renamed_columns(fields)
    if renamed:
        raise RuntimeError(
            f"{label}: the files use other names for the columns "
            f"{', '.join(renamed)}. The load stops, because it reads file "
            f"columns by table column name."
        )


def _renamed_columns(
    fields: list[dict[str, Any]], prefix: str = ""
) -> list[str]:
    """The columns, nested ones included, with another name in the files."""
    renamed: list[str] = []
    for field in fields:
        name = f"{prefix}{field['name']}"
        metadata = field.get("metadata") or {}
        if metadata.get("delta.columnMapping.physicalName") != field["name"]:
            renamed.append(name)
        renamed.extend(
            _renamed_columns(_nested_fields(field["type"]), f"{name}.")
        )
    return renamed


def _nested_fields(kind: Any) -> list[dict[str, Any]]:
    """The struct fields inside a Delta type, through arrays and maps."""
    if not isinstance(kind, dict):
        return []
    if kind.get("type") == "struct":
        return list(kind.get("fields", []))
    return [
        field
        for key in ("elementType", "keyType", "valueType")
        for field in _nested_fields(kind.get(key))
    ]


def _only(names: list[str], what: str) -> str:
    """The single name in ``names``, or an error that lists them."""
    if len(names) != 1:
        raise RuntimeError(
            f"Expected exactly one {what}; the profile can read "
            f"{len(names)}: {', '.join(names) or 'none'}."
        )
    return names[0]


def _quote(name: str) -> str:
    """A share, schema or table name made safe for a URL path segment."""
    return urllib.parse.quote(name, safe="")
