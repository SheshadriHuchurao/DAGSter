"""Unit tests for sharkninja.scintilla._api, with a fake HTTP session.

The tests also check that messages contain no secret and no pre-signed URL.
"""

# Unit tests may access protected members (AGENTS.md).
# pylint: disable=protected-access

import base64
import io
import json
import pathlib
import threading
import time
from typing import Any, Optional
from unittest import mock

import pytest
import requests

from sharkninja.scintilla import _api, _constants, _schema

_SECRET = "s3cr3t-value"
_SIGNED_URL = "https://files.example.com/part-0.parquet?X-Amz-Signature=abc"
_LOCATION = ("share", "schema", "table")
_PAST_DATE = "Wed, 21 Oct 2015 07:28:00 GMT"


def _response(
    status: int = 200,
    body: Any = None,
    headers: Optional[dict[str, str]] = None,
    content: bytes = b"",
) -> requests.Response:
    """A real Response. A str body is raw text. Another body is JSON."""
    response = requests.Response()
    response.status_code = status
    response.headers.update(headers or {})
    text = body if isinstance(body, str) else json.dumps(body)
    response._content = content or text.encode()
    response.raw = io.BytesIO(response._content)
    return response


def _profile_json(**overrides: Any) -> str:
    """A valid profile, with fields replaced or removed (value None)."""
    raw: dict[str, Any] = {
        "shareCredentialsVersion": 2,
        "type": "oauth_client_credentials",
        "endpoint": "https://sharing.example.com/delta/",
        "tokenEndpoint": "https://auth.example.com/token",
        "clientId": "client-id",
        "clientSecret": _SECRET,
    }
    raw.update(overrides)
    return json.dumps({k: v for k, v in raw.items() if v is not None})


def _profile() -> _api.Profile:
    """A parsed valid profile."""
    return _api.Profile.from_json(_profile_json())


def _token_response() -> requests.Response:
    """A successful token response."""
    return _response(body={"access_token": "bearer-token"})


def _names(*names: str, next_page: Optional[str] = None) -> requests.Response:
    """A list endpoint page."""
    body: dict[str, Any] = {"items": [{"name": name} for name in names]}
    if next_page:
        body["nextPageToken"] = next_page
    return _response(body=body)


def _session(*responses: requests.Response) -> mock.MagicMock:
    """A session that answers with ``responses`` in order."""
    session = mock.MagicMock()
    session.request.side_effect = list(responses)
    return session


def _client(
    *responses: requests.Response,
) -> tuple[_api.Client, mock.MagicMock]:
    """A client whose session answers with ``responses`` in order."""
    session = _session(*responses)
    return _api.Client(_profile(), mock.MagicMock(), session), session


def _ndjson(*lines: dict[str, Any], version: str = "42") -> requests.Response:
    """A query response with the given action lines."""
    text = "\n".join(json.dumps(line) for line in lines) + "\n\n"
    return _response(body=text, headers={"Delta-Table-Version": version})


def _metadata(mode: Optional[str] = None) -> dict[str, Any]:
    """A delta-format metaData action, partitioned by a date column."""
    types = {"sales": "decimal(18,2)", "bus_dt": "date", "charges": {}}
    fields = [{"name": name, "type": kind} for name, kind in types.items()]
    delta = {
        "schemaString": json.dumps({"fields": fields}),
        "partitionColumns": ["bus_dt"],
        "configuration": {"delta.columnMapping.mode": mode} if mode else {},
    }
    return {"metaData": {"deltaMetadata": delta}}


def _file(file_id: str, size: int, **add_fields: Any) -> dict[str, Any]:
    """A delta-format file action."""
    add = {
        "path": _SIGNED_URL,
        "size": size,
        "partitionValues": {"bus_dt": "2026-10-12"},
        **add_fields,
    }
    return {"file": {"id": file_id, "deltaSingleAction": {"add": add}}}


class TestProfile:
    """Parsing the profile Walmart issued."""

    def test_valid_profile_is_parsed(self) -> None:
        """It reads each field and drops the slash. repr hides secrets."""
        profile = _profile()
        assert profile == _api.Profile(
            "https://sharing.example.com/delta",
            "https://auth.example.com/token",
            "client-id",
            _SECRET,
        )
        assert _SECRET not in repr(profile)

    @pytest.mark.parametrize(
        ("text", "message"),
        [
            ('{"clientSecret": "' + _SECRET, "not valid JSON"),
            ("[]", "JSON object"),
            (
                _profile_json(shareCredentialsVersion=1),
                "must have shareCredentialsVersion 2",
            ),
            (_profile_json(type=_SECRET), "must have type"),
            (
                _profile_json(clientId=None, clientSecret=" "),
                "missing clientId, clientSecret",
            ),
        ],
    )
    def test_invalid_profile_raises(self, text: str, message: str) -> None:
        """Each error names its fault. No error shows the secret."""
        with pytest.raises(ValueError, match=message) as error:
            _api.Profile.from_json(text)
        assert _SECRET not in str(error.value)

    @mock.patch("sharkninja.scintilla._api.dagster.EnvVar")
    def test_load_profile(self, mock_envvar: mock.MagicMock) -> None:
        """The loader reads the variable. An error names an unset variable."""
        mock_envvar.return_value.get_value.return_value = _profile_json()
        assert _api.load_profile() == _profile()
        mock_envvar.return_value.get_value.return_value = None
        with pytest.raises(ValueError, match=_constants.PROFILE_ENV_VAR):
            _api.load_profile()

    @mock.patch("sharkninja.scintilla._api.dagster.EnvVar")
    def test_load_profile_of_another_feed(
        self, mock_envvar: mock.MagicMock
    ) -> None:
        """The loader reads the given variable. Errors name that variable."""
        name = _constants.CA_FEED.profile_env_var
        mock_envvar.return_value.get_value.return_value = "not json"
        with pytest.raises(ValueError, match=f"{name} is not valid JSON"):
            _api.load_profile(name)
        mock_envvar.assert_called_with(name)
        mock_envvar.return_value.get_value.return_value = None
        with pytest.raises(ValueError, match=f"{name} is not set"):
            _api.load_profile(name)


class TestRequestToken:
    """The client-credentials grant."""

    def test_sends_basic_credentials_and_grant(self) -> None:
        """The request uses Basic auth. The body sends a form-encoded grant."""
        session = _session(_token_response())
        token = _api.request_token(_profile(), session, mock.MagicMock())
        assert token == ("bearer-token", None)
        call = session.request.call_args
        assert call.args == ("POST", "https://auth.example.com/token")
        expected = base64.b64encode(f"client-id:{_SECRET}".encode()).decode()
        assert call.kwargs["headers"]["Authorization"] == f"Basic {expected}"
        assert call.kwargs["data"] == {"grant_type": "client_credentials"}

    @pytest.mark.parametrize(
        ("response", "message"),
        [
            (_response(body={"error": "x"}), "no access_token"),
            (_response(body="<html>"), "not JSON"),
            (_response(body=["x"]), "not an object"),
            (
                _response(
                    401, {"error": "invalid_client", "errorCode": _SIGNED_URL}
                ),
                "HTTP 401$",
            ),
            (_response(404, f"<html>{_SIGNED_URL}</html>"), "HTTP 404$"),
        ],
    )
    def test_bad_response_raises(
        self, response: requests.Response, message: str
    ) -> None:
        """Each error names its fault, once. No error shows a secret or URL."""
        session = _session(response)
        with pytest.raises(RuntimeError, match=message) as error:
            _api.request_token(_profile(), session, mock.MagicMock())
        for leaked in (_SECRET, "Signature"):
            assert leaked not in str(error.value)
        assert session.request.call_count == 1


class TestTokenRenewal:
    """The client asks for a new token shortly before the old one expires."""

    @mock.patch("sharkninja.scintilla._api.time.monotonic")
    def test_renews_before_expiry(self, mock_clock: mock.MagicMock) -> None:
        """The client replaces a 30-minute token 5 minutes early."""
        mock_clock.side_effect = [0, 1499, 1500, 1500]
        session = _session(
            _response(body={"access_token": "t1", "expires_in": "1800"}),
            _names("a"),
            _names("b"),
            _response(body={"access_token": "t2", "expires_in": 1800}),
            _names("c"),
        )
        client = _api.Client(_profile(), mock.MagicMock(), session)
        for _ in range(3):
            client._list_names("/shares")
        bearers = [
            call.kwargs["headers"]["Authorization"]
            for call in session.request.call_args_list
            if "headers" in call.kwargs and "data" not in call.kwargs
        ]
        assert bearers == ["Bearer t1", "Bearer t1", "Bearer t2"]

    @mock.patch("sharkninja.scintilla._api.time.monotonic")
    def test_assumes_30_minutes_without_lifetime(
        self, mock_clock: mock.MagicMock
    ) -> None:
        """Without expires_in, the client renews after 25 minutes."""
        mock_clock.side_effect = [0, 1499, 1500, 1500]
        client, session = _client(
            _token_response(),
            _names("a"),
            _names("b"),
            _token_response(),
            _names("c"),
        )
        for _ in range(3):
            client._list_names("/shares")
        assert session.request.call_count == 5

    @mock.patch("sharkninja.scintilla._api.time.sleep")
    @mock.patch("sharkninja.scintilla._api.time.monotonic")
    def test_a_retry_after_a_long_wait_gets_a_new_token(
        self, mock_clock: mock.MagicMock, _: mock.MagicMock
    ) -> None:
        """The token expires during the retry wait, so the retry renews it."""
        mock_clock.side_effect = [0, 1600, 1600]
        session = _session(
            _response(body={"access_token": "t1", "expires_in": 1800}),
            _response(503, headers={"Retry-After": "300"}),
            _response(body={"access_token": "t2", "expires_in": 1800}),
            _names("a"),
        )
        client = _api.Client(_profile(), mock.MagicMock(), session)
        assert client._list_names("/shares") == ["a"]
        bearers = [
            call.kwargs["headers"]["Authorization"]
            for call in session.request.call_args_list
            if "data" not in call.kwargs
        ]
        assert bearers == ["Bearer t1", "Bearer t2"]


class TestQueryVersion:
    """A query for one table version renews its download links."""

    def test_sends_the_version_and_reads_link_expiry(self) -> None:
        """The body asks for the version. Expiry is in epoch seconds."""
        action = _file("f1", 3)
        action["file"]["expirationTimestamp"] = 1_700_000_000_000
        client, session = _client(
            _token_response(), _ndjson(action, version="7")
        )
        snapshot = client.query_version(_LOCATION, 7)
        assert session.request.call_args.kwargs["json"] == {"version": 7}
        assert snapshot.version == 7
        assert snapshot.files[0].expires_at == 1_700_000_000.0


def _linked(file_id: str, expires_in: float) -> _api.SharedFile:
    """A shared file whose link expires ``expires_in`` seconds from now."""
    return _api.SharedFile(
        file_id,
        f"{_SIGNED_URL}&f={file_id}",
        3,
        expires_at=time.time() + expires_in,
    )


class TestFileLinks:
    """Downloads use links that are still valid."""

    def test_valid_links_are_used_as_they_are(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A link with an hour left needs no new query."""
        client = mock.MagicMock()
        shared_file = _linked("f1", 3600)
        links = _api.FileLinks(
            client, _LOCATION, _api.TableSnapshot(7, (shared_file,))
        )
        links.download(shared_file, tmp_path / "p")
        client.download.assert_called_once_with(shared_file, tmp_path / "p")
        client.query_version.assert_not_called()

    def test_expiring_links_are_renewed_once(
        self, tmp_path: pathlib.Path
    ) -> None:
        """One query at the same version renews the links of all files."""
        old = (_linked("f1", 60), _linked("f2", 60))
        new = (_linked("f1", 3600), _linked("f2", 3600), _linked("f3", 3600))
        client = mock.MagicMock()
        client.query_version.return_value = _api.TableSnapshot(7, new)
        links = _api.FileLinks(client, _LOCATION, _api.TableSnapshot(7, old))
        for shared_file in old:
            links.download(shared_file, tmp_path / shared_file.id)
        client.query_version.assert_called_once_with(_LOCATION, 7)
        assert [call.args[0] for call in client.download.call_args_list] == [
            new[0],
            new[1],
        ]

    @pytest.mark.parametrize(
        "renewed",
        [
            _api.TableSnapshot(7, (_linked("f1", 3600),)),
            _api.TableSnapshot(8, (_linked("f1", 3600), _linked("f2", 3600))),
        ],
    )
    def test_other_files_stop_the_load(
        self, renewed: _api.TableSnapshot, tmp_path: pathlib.Path
    ) -> None:
        """A missing file or another version would mix table versions."""
        old = (_linked("f1", 60), _linked("f2", 60))
        client = mock.MagicMock()
        client.query_version.return_value = renewed
        links = _api.FileLinks(client, _LOCATION, _api.TableSnapshot(7, old))
        with pytest.raises(RuntimeError, match="lists other files"):
            links.download(old[0], tmp_path / "p")
        client.download.assert_not_called()

    @pytest.mark.parametrize("retry_fails", [False, True])
    def test_a_download_that_outlasts_its_link_gets_one_more_try(
        self, retry_fails: bool, tmp_path: pathlib.Path
    ) -> None:
        """A retry after the link expires uses a new link."""
        clock = [0.0]
        old = _api.SharedFile("f1", _SIGNED_URL, 3, expires_at=360)
        new = _api.SharedFile("f1", f"{_SIGNED_URL}&new", 3, expires_at=4000)
        failure = RuntimeError("download of file f1 failed with HTTP 400")

        def download(shared_file: _api.SharedFile, _: pathlib.Path) -> int:
            clock[0] = 400.0
            if shared_file is old or retry_fails:
                raise failure
            return 3

        client = mock.MagicMock()
        client.download.side_effect = download
        client.query_version.return_value = _api.TableSnapshot(7, (new,))
        links = _api.FileLinks(
            client, _LOCATION, _api.TableSnapshot(7, (old,))
        )
        with mock.patch(
            "sharkninja.scintilla._api.time.time", lambda: clock[0]
        ):
            if retry_fails:
                with pytest.raises(RuntimeError, match="HTTP 400"):
                    links.download(old, tmp_path / "p")
            else:
                assert links.download(old, tmp_path / "p") == 3
        assert [c.args[0] for c in client.download.call_args_list] == [
            old,
            new,
        ]
        client.query_version.assert_called_once_with(_LOCATION, 7)

    def test_a_failure_with_a_valid_link_is_not_retried(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Only an expiring link earns another try."""
        shared_file = _linked("f1", 3600)
        client = mock.MagicMock()
        client.download.side_effect = RuntimeError("failed with HTTP 404")
        links = _api.FileLinks(
            client, _LOCATION, _api.TableSnapshot(7, (shared_file,))
        )
        with pytest.raises(RuntimeError, match="HTTP 404"):
            links.download(shared_file, tmp_path / "p")
        assert client.download.call_count == 1
        client.query_version.assert_not_called()


class TestRetries:
    """Throttling and server errors."""

    @mock.patch("sharkninja.scintilla._api.time.sleep")
    def test_waits_follow_retry_after_then_backoff(
        self, mock_sleep: mock.MagicMock
    ) -> None:
        """Retry-After sets the wait. Else it doubles, up to a cap."""
        throttled = _response(429, headers={"Retry-After": "7"})
        session = _session(
            throttled,
            _response(501),
            _response(503, headers={"Retry-After": _PAST_DATE}),
            _response(
                503, headers={"Retry-After": "Sun Nov  6 08:49:37 1994"}
            ),
            _response(503, headers={"Retry-After": "99999"}),
            _token_response(),
        )
        _api.request_token(_profile(), session, mock.MagicMock())
        waits = [call.args[0] for call in mock_sleep.call_args_list]
        assert waits == [7, 2, 0, 0, _constants.MAX_RETRY_WAIT_SECONDS]
        assert throttled.raw.closed

    @mock.patch("sharkninja.scintilla._api.time.sleep")
    def test_gives_up_after_max_retries(
        self, mock_sleep: mock.MagicMock
    ) -> None:
        """The client raises the last failure after its final retry."""
        session = _session(
            *[_response(500, "boom")] * (_constants.MAX_RETRIES + 1)
        )
        with pytest.raises(RuntimeError, match="HTTP 500"):
            _api.request_token(_profile(), session, mock.MagicMock())
        assert mock_sleep.call_count == _constants.MAX_RETRIES

    @mock.patch("sharkninja.scintilla._api.time.sleep")
    def test_connection_errors_retry_without_the_url(
        self, mock_sleep: mock.MagicMock
    ) -> None:
        """The client retries connection errors. The last error has no URL."""
        failure = requests.ConnectionError(f"Max retries for {_SIGNED_URL}")
        session = mock.MagicMock()
        session.request.side_effect = [failure, _token_response()]
        assert _api.request_token(_profile(), session, mock.MagicMock())

        session = mock.MagicMock()
        session.request.side_effect = failure
        with pytest.raises(RuntimeError, match="ConnectionError") as error:
            _api.request_token(_profile(), session, mock.MagicMock())
        assert "Signature" not in str(error.value)
        # A chained error would print the URL in the traceback.
        assert error.value.__context__ is None
        assert mock_sleep.call_count == 1 + _constants.MAX_RETRIES


class TestLocate:
    """Finding the one share and schema that the profile can read."""

    def test_follows_pages_and_quotes_names(self) -> None:
        """The client follows pages. It reuses the token. It quotes names."""
        client, session = _client(
            _token_response(),
            _names("my share", next_page="page-2"),
            _response(body={"items": [{"other": 1}]}),
            _names("the schema"),
        )
        assert client.locate() == ("my share", "the schema")

        first, second, third = session.request.call_args_list[1:]
        assert first.args[1] == "https://sharing.example.com/delta/shares"
        assert first.kwargs["headers"]["Authorization"] == (
            "Bearer bearer-token"
        )
        assert "pageToken" not in first.kwargs["params"]
        assert second.kwargs["params"]["pageToken"] == "page-2"
        assert third.args[1].endswith("/shares/my%20share/schemas")

    @pytest.mark.parametrize(
        ("responses", "message"),
        [
            ([_names("a", "b")], "exactly one share.*2: a, b"),
            ([_names("a"), _names()], "schema in share a.*none"),
        ],
    )
    def test_not_exactly_one_raises(
        self, responses: list[requests.Response], message: str
    ) -> None:
        """The load does not guess between shares or schemas."""
        client, _ = _client(_token_response(), *responses)
        with pytest.raises(RuntimeError, match=message):
            client.locate()


class TestQueryTable:
    """Parsing a table query's newline-delimited response."""

    def test_files_and_version_are_parsed(self) -> None:
        """The parser skips protocol lines. It keeps files, columns, types."""
        top_url = _file("f2", 20)
        top_url["file"]["url"] = "https://files.example.com/top"
        client, session = _client(
            _token_response(),
            _ndjson({"protocol": {}}, _metadata(), _file("f1", 10), top_url),
        )
        snapshot = client.query_table("share", "schema", "a/b")

        assert snapshot.version == 42
        assert [(f.id, f.size, f.url) for f in snapshot.files] == [
            ("f1", 10, _SIGNED_URL),
            ("f2", 20, "https://files.example.com/top"),
        ]
        assert snapshot.files[0].partition_values == {"bus_dt": "2026-10-12"}
        assert "Signature" not in repr(snapshot.files[0])
        assert snapshot.partition_types == {"bus_dt": "date"}
        assert snapshot.columns == (
            _schema.Column("sales", "decimal(18,2)"),
            _schema.Column("bus_dt", "date"),
            _schema.Column("charges", "complex"),
        )
        call = session.request.call_args_list[1]
        assert call.args == (
            "POST",
            "https://sharing.example.com/delta/shares/share/schemas/schema"
            "/tables/a%2Fb/query",
        )
        assert call.kwargs["json"] == {}
        assert call.kwargs["headers"]["delta-sharing-capabilities"] == (
            _constants.CAPABILITIES_VALUE
        )

    def test_column_mapping_none_is_accepted(self) -> None:
        """The parser treats an explicit 'none' mode as no mode."""
        client, _ = _client(_token_response(), _ndjson(_metadata("none")))
        assert not client.query_table(*_LOCATION).files

    @pytest.mark.parametrize(
        ("response", "message"),
        [
            (_ndjson(version=""), "Delta-Table-Version"),
            (_ndjson({"somethingElse": {}}), "unexpected action"),
            (
                _ndjson({"file": {"deltaSingleAction": {"remove": {}}}}),
                "expected add",
            ),
            (
                _ndjson(_file("f9", 10, deletionVector={"cardinality": 3})),
                "f9 has a deletion vector",
            ),
            (_ndjson(_metadata("id")), "column mapping mode 'id'"),
        ],
    )
    def test_unreadable_response_raises(
        self, response: requests.Response, message: str
    ) -> None:
        """A response the load cannot read correctly stops it."""
        client, _ = _client(_token_response(), response)
        with pytest.raises(RuntimeError, match=message):
            client.query_table(*_LOCATION)


def _mapped(
    name: str, physical: Optional[str], kind: Any = "string"
) -> dict[str, Any]:
    """A schema field with a column mapping file name, or none."""
    metadata: dict[str, Any] = {"delta.columnMapping.id": 1}
    if physical is not None:
        metadata["delta.columnMapping.physicalName"] = physical
    return {"name": name, "type": kind, "metadata": metadata}


def _mapped_metadata(*fields: dict[str, Any]) -> dict[str, Any]:
    """A metaData action with column mapping mode 'name'."""
    delta = {
        "schemaString": json.dumps({"fields": list(fields)}),
        "partitionColumns": [],
        "configuration": {"delta.columnMapping.mode": "name"},
    }
    return {"metaData": {"deltaMetadata": delta}}


class TestColumnMapping:
    """Column mapping loads only while file and table names match."""

    def test_matching_file_names_are_accepted(self) -> None:
        """Walmart's store_invt has mode 'name' and no renamed column."""
        nested = {
            "type": "array",
            "elementType": {
                "type": "struct",
                "fields": [_mapped("method", "method")],
            },
        }
        metadata = _mapped_metadata(
            _mapped("store_nbr", "store_nbr", "long"),
            _mapped("methods", "methods", nested),
        )
        client, _ = _client(_token_response(), _ndjson(metadata))
        assert client.query_table(*_LOCATION).columns == (
            _schema.Column("store_nbr", "long"),
            _schema.Column("methods", "complex"),
        )

    @pytest.mark.parametrize(
        ("field", "column"),
        [
            (_mapped("store_number", "store_nbr"), "store_number"),
            (_mapped("store_nbr", None), "store_nbr"),
            (
                _mapped(
                    "charges",
                    "charges",
                    {
                        "type": "map",
                        "keyType": "string",
                        "valueType": {
                            "type": "struct",
                            "fields": [_mapped("amount", "col-5f3a")],
                        },
                    },
                ),
                "charges.amount",
            ),
        ],
    )
    def test_other_file_names_stop_the_load(
        self, field: dict[str, Any], column: str
    ) -> None:
        """A renamed column would load as empty, so the load stops."""
        metadata = _mapped_metadata(_mapped("bus_dt", "bus_dt"), field)
        client, _ = _client(_token_response(), _ndjson(metadata))
        with pytest.raises(RuntimeError, match=f"columns {column}\\. The"):
            client.query_table(*_LOCATION)


class TestChangedValues:
    """The partition values touched since a table version."""

    def test_collects_values_from_adds_and_removes(self) -> None:
        """Both a new file and a removed file mark their date as changed."""
        removed = {"remove": {"partitionValues": {"bus_dt": "2023-10-01"}}}
        response = _ndjson(
            {"protocol": {}},
            _file("f1", 1),
            {"file": {"deltaSingleAction": removed}},
        )
        client, session = _client(_token_response(), response)

        assert client.changed_values(_LOCATION, (6, 9), "bus_dt") == {
            "2026-10-12",
            "2023-10-01",
        }
        call = session.request.call_args_list[1]
        assert call.args[1].endswith("/tables/table/query")
        assert call.kwargs["json"] == {
            "startingVersion": 6,
            "endingVersion": 9,
        }

    @pytest.mark.parametrize(
        ("action", "message"),
        [
            ({"remove": {"partitionValues": {"bus_dt": None}}}, "no bus_dt"),
            ({"remove": {"partitionValues": {}}}, "no bus_dt"),
            ({"remove": {}}, "no bus_dt"),
            ({"cdf": {}}, "one add or one remove"),
            ({"add": {}, "remove": {}}, "one add or one remove"),
        ],
    )
    def test_unreadable_change_raises(
        self, action: dict[str, Any], message: str
    ) -> None:
        """A change that the load cannot replace stops the load."""
        client, _ = _client(
            _token_response(),
            _ndjson({"file": {"deltaSingleAction": action}}),
        )
        with pytest.raises(RuntimeError, match=message):
            client.changed_values(_LOCATION, (6, 9), "bus_dt")

    def test_server_error_raises(self) -> None:
        """An expired version history is an error, not an empty change."""
        client, _ = _client(_token_response(), _response(400, "too old"))
        with pytest.raises(
            RuntimeError, match="changes of share.schema.table"
        ):
            client.changed_values(_LOCATION, (1, 9), "bus_dt")


class TestDownload:
    """Saving a pre-signed file."""

    def test_each_thread_gets_its_own_session(self) -> None:
        """Without a given session, downloads never share one across threads."""
        client = _api.Client(_profile(), mock.MagicMock())
        sessions: list[object] = []

        def grab() -> None:
            sessions.append(client._download_session())
            sessions.append(client._download_session())

        threads = [threading.Thread(target=grab) for _ in range(3)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert len({id(s) for s in sessions}) == 3

    def test_writes_the_file_without_the_bearer_token(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The download uses the given session. It sends no bearer token."""
        client, session = _client(_response(content=b"x" * 2_500_000))
        destination = tmp_path / "part.parquet"

        written = client.download(
            _api.SharedFile("f1", _SIGNED_URL, 2_500_000), destination
        )

        assert written == destination.stat().st_size == 2_500_000
        kwargs = session.request.call_args.kwargs
        assert "headers" not in kwargs
        assert kwargs["stream"] is True

    @pytest.mark.parametrize(
        ("response", "size", "message"),
        [
            (_response(content=b"abc"), 99, "downloaded 3 bytes"),
            (
                _response(403, "<Error>SignatureDoesNotMatch</Error>"),
                1,
                "file f1 failed with HTTP 403$",
            ),
        ],
    )
    def test_bad_download_raises(
        self,
        tmp_path: pathlib.Path,
        response: requests.Response,
        size: int,
        message: str,
    ) -> None:
        """A short or failed download raises. The error has no URL or body."""
        client, _ = _client(response)
        with pytest.raises(RuntimeError, match=message) as error:
            client.download(
                _api.SharedFile("f1", _SIGNED_URL, size), tmp_path / "p"
            )
        assert (tmp_path / "p").exists() == response.ok
        assert "Signature" not in str(error.value)

    @mock.patch("sharkninja.scintilla._api.time.sleep")
    def test_broken_transfer_restarts_the_file(
        self, mock_sleep: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """A dropped transfer restarts the file. The last error has no URL."""
        failure = requests.ConnectionError(f"Connection broken: {_SIGNED_URL}")
        broken = [_response(content=b"x") for _ in range(6)]
        for response in broken:
            setattr(response, "iter_content", mock.Mock(side_effect=failure))
        shared_file = _api.SharedFile("f1", _SIGNED_URL, 1)
        client, _ = _client(broken[0], _response(content=b"x"))
        assert client.download(shared_file, tmp_path / "p") == 1
        client, _ = _client(*broken)
        with pytest.raises(RuntimeError, match="file f1 stopped") as error:
            client.download(shared_file, tmp_path / "p")
        assert "Signature" not in str(error.value)
        assert error.value.__suppress_context__
        assert mock_sleep.call_count == 1 + _constants.MAX_RETRIES
