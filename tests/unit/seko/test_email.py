"""Tests for the Graph mail resource.

The two things worth defending here are the shape of the message query,
where one missing clause turns a 1 KB response into a 20 MB one, and
the retry behaviour, which must not paper over a bad credential.
"""

import datetime
import pathlib
from unittest import mock

import pytest

import dagster
from sharkninja.seko import email

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_LOGGER = mock.MagicMock()


def _resource() -> tuple[email.Resource, mock.MagicMock]:
    """A resource and the session standing in for Graph.

    The session is handed back separately because the attribute on the
    resource is annotated as a real one, so assertions made through it
    would be checked against the real signature.
    """
    resource = email.Resource(
        mailbox="mailbox@sharkninja.com",
        tenant_id="tenant",
        client_id="client",
        client_secret="secret",
    )
    # Not spec'd: the point is to stand in for the session, and a
    # spec resolves `.get` to the real signature, which has no
    # `.return_value` to set.
    session = mock.MagicMock()
    resource._session = session
    return resource, session


def _response(
    status: int = 200,
    payload: object = None,
    headers: object = None,
) -> mock.MagicMock:
    """One HTTP response."""
    response = mock.MagicMock()
    response.status_code = status
    response.headers = headers or {}
    response.json.return_value = payload or {"value": []}
    response.__enter__ = mock.MagicMock(return_value=response)
    response.__exit__ = mock.MagicMock(return_value=False)
    return response


class TestMessageQuery:
    """Tests the query the resource sends."""

    def test_narrows_the_expanded_attachments(self) -> None:
        """Without the nested `$select`, Graph returns every
        attachment's content as well: the message holding the history
        archive answers in 20 MB rather than 1.3 KB, every tick."""
        resource, session = _resource()
        session.get.return_value = _response()
        resource.list_messages(
            datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
            _LOGGER,
        )
        url = session.get.call_args.args[0]
        assert "attachments%28%24select%3D" in url or (
            "attachments($select=" in url
        )
        assert "contentBytes" not in url

    def test_bounds_the_listing_by_time(self) -> None:
        """A tick reads only what has arrived since the last one."""
        resource, session = _resource()
        session.get.return_value = _response()
        resource.list_messages(
            datetime.datetime(2026, 9, 17, tzinfo=datetime.timezone.utc),
            _LOGGER,
        )
        url = session.get.call_args.args[0]
        assert "2026-09-17T00%3A00%3A00Z" in url or "2026-09-17" in url

    def test_follows_every_page(self) -> None:
        """One page holds 50 messages and the mailbox holds more."""
        resource, session = _resource()
        first = _response(
            payload={
                "value": [_graph_message("a")],
                "@odata.nextLink": "https://graph/next",
            }
        )
        second = _response(payload={"value": [_graph_message("b")]})
        session.get.side_effect = [first, second]
        messages = resource.list_messages(
            datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
            _LOGGER,
        )
        assert [message.identifier for message in messages] == ["a", "b"]


class TestRetries:
    """Tests what is retried and what is not."""

    def test_retries_when_throttled(self) -> None:
        """Graph throttles a burst of downloads; backing off is the
        documented response."""
        resource, session = _resource()
        session.get.side_effect = [
            _response(status=429, headers={"Retry-After": "0"}),
            _response(status=200),
        ]
        with mock.patch("time.sleep"):
            response = resource._request("https://graph/x", _LOGGER)
        assert response.status_code == 200
        assert session.get.call_count == 2

    def test_does_not_retry_an_authorisation_failure(self) -> None:
        """A 403 means the app registration or its mailbox scope is
        wrong. Retrying buries that behind a timeout."""
        resource, session = _resource()
        session.get.return_value = _response(status=403)
        with mock.patch("time.sleep") as sleeping:
            resource._request("https://graph/x", _LOGGER)
        assert session.get.call_count == 1
        sleeping.assert_not_called()

    def test_honours_retry_after(self) -> None:
        """The service says how long to wait; guessing is worse."""
        assert (
            email._retry_delay(
                _response(status=429, headers={"Retry-After": "42"}), 0
            )
            == 42
        )

    def test_backs_off_when_it_does_not(self) -> None:
        """Otherwise widen the gap each time rather than hammering."""
        assert email._retry_delay(_response(status=500), 3) == 8


class TestCredentials:
    """Tests the token exchange."""

    def test_reports_a_rejected_secret_without_echoing_it(self) -> None:
        """A failed token response can quote the request back, and the
        secret with it, so the body is never surfaced."""
        resource, _ = _resource()
        failure = mock.MagicMock()
        failure.ok = False
        failure.status_code = 401
        with mock.patch("requests.post", return_value=failure):
            with pytest.raises(dagster.Failure) as raised:
                resource._access_token()
        message = str(raised.value)
        assert "client secret" in message
        assert "secret" not in message.replace("client secret", "")


class TestAttachment:
    """Tests reading an attachment's name."""

    def test_tolerates_a_trailing_space_before_the_extension(self) -> None:
        """One invoice is named `... $2,360.75 .xls`."""
        attachment = email.Attachment(
            identifier="a", name="SEK202634-SHA 08-17 $2,360.75 .xls", size=1
        )
        assert attachment.suffix == ".xls"

    def test_recognises_an_archive(self) -> None:
        """Eight months of history arrived as one."""
        assert (
            email.Attachment(
                identifier="a", name="Manifest-2026.zip", size=1
            ).suffix
            == ".zip"
        )


class TestDownload:
    """Tests fetching an attachment."""

    def test_streams_to_disk(self, tmp_path: pathlib.Path) -> None:
        """A 15 MB archive is never held whole in memory."""
        resource, session = _resource()
        response = _response()
        response.iter_content.return_value = [b"one", b"two"]
        session.get.return_value = response
        path = resource.download_attachment(
            "msg",
            email.Attachment(identifier="a", name="x.xls", size=6),
            tmp_path,
            _LOGGER,
        )
        assert path.read_bytes() == b"onetwo"
        response.iter_content.assert_called_once()


def _graph_message(identifier: str) -> dict[str, object]:
    """One of Graph's message objects."""
    return {
        "id": identifier,
        "receivedDateTime": "2026-09-17T14:57:30Z",
        "subject": "Invoice",
        "from": {"emailAddress": {"address": "Corp.Billing@Seko.com"}},
        "toRecipients": [{"emailAddress": {"address": "A@SharkNinja.com"}}],
        "ccRecipients": [],
        "attachments": [{"id": "att", "name": "x.xls", "size": 10}],
    }


class TestMessageParsing:
    """Tests reading one of Graph's message objects."""

    def test_lower_cases_addresses_for_comparison(self) -> None:
        """Graph preserves the sender's capitalisation; our allow-list
        is written in lower case."""
        message = email._to_message(_graph_message("m"))
        assert message.sender == "corp.billing@seko.com"
        assert message.recipients == ("a@sharkninja.com",)

    def test_reads_the_received_time_as_utc(self) -> None:
        """The cursor is compared against it."""
        message = email._to_message(_graph_message("m"))
        assert message.received_at.tzinfo is not None
        assert message.received_at.year == 2026
