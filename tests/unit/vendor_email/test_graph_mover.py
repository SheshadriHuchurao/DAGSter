"""Tests the cleanup mover's one write and the token renewal on a 401."""

import datetime
import pathlib
import urllib.parse
from unittest import mock

import pytest
import requests

import dagster
from sharkninja.seko import email
from sharkninja.vendor_email import _constants, _graph
from tests.unit.seko import test_email as seko_email_tests
from tests.unit.vendor_email import test_graph as graph_tests

# It is fine for tests to access protected members.
# pylint: disable=protected-access


class TestMover:
    """Tests the cleanup job's one write."""

    def test_lists_every_old_message_in_any_folder_before_deleting(
        self,
    ) -> None:
        """The whole mailbox, every page, filtered only by receipt time."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.get.side_effect = [
            seko_email_tests._response(
                payload={
                    "value": [{"id": "m1"}, {"id": "m2"}],
                    "@odata.nextLink": "https://graph.example/next",
                }
            ),
            seko_email_tests._response(
                payload={"value": [{"id": "m2"}, {"id": "m3"}]}
            ),
        ]
        cutoff = datetime.datetime(
            2026, 10, 1, 6, tzinfo=datetime.timezone.utc
        )
        assert mover.list_received_before(cutoff, graph_tests._LOGGER) == (
            "m1",
            "m2",
            "m3",
        )
        first = urllib.parse.unquote_plus(
            session.get.call_args_list[0].args[0]
        )
        assert "/users/smarketing@sharkninja.com/messages?" in first
        assert "$filter=receivedDateTime lt 2026-10-01T06:00:00Z" in first
        assert "mailFolders" not in first and "parentFolderId" not in first
        session.post.assert_not_called()

    def test_deletes_permanently(self) -> None:
        """Past Deleted Items, so the mailbox quota frees at once."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.post.return_value = mock.MagicMock(status_code=204, ok=True)
        assert mover.delete_permanently("m1", graph_tests._LOGGER)
        assert session.post.call_args.args[0].endswith(
            "/users/smarketing%40sharkninja.com/messages/m1/permanentDelete"
        )
        assert "json" not in session.post.call_args.kwargs

    def test_a_message_already_gone_is_not_an_error(self) -> None:
        """Someone may have deleted it by hand in the meantime."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.post.return_value = mock.MagicMock(status_code=404, ok=False)
        assert not mover.delete_permanently("m1", graph_tests._LOGGER)

    def test_a_second_401_on_the_delete_names_the_token_not_the_role(
        self,
    ) -> None:
        """A renewed token that Graph rejects is a credential fault."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.post.return_value = mock.MagicMock(status_code=401, ok=False)
        with (
            mock.patch.object(
                _graph.MailMover, "_access_token", return_value="new"
            ),
            pytest.raises(dagster.Failure, match="renewed token") as raised,
        ):
            mover.delete_permanently(
                "m1", graph_tests._LOGGER, sleep=mock.MagicMock()
            )
        assert "Mail.ReadWrite" not in str(raised.value.description)

    def test_a_refusal_fails_naming_the_role(self) -> None:
        """A 403 means the RBAC scope is wrong, not a transient fault, so
        it is not retried."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.post.return_value = mock.MagicMock(status_code=403, ok=False)
        sleep = mock.MagicMock()
        with pytest.raises(dagster.Failure, match="Mail.ReadWrite"):
            mover.delete_permanently("m1", graph_tests._LOGGER, sleep=sleep)
        assert session.post.call_count == 1
        sleep.assert_not_called()

    def test_another_refusal_fails_without_blaming_the_role(self) -> None:
        """A 400 is neither transient nor a permission problem."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.post.return_value = mock.MagicMock(status_code=400, ok=False)
        with pytest.raises(dagster.Failure, match="HTTP 400") as raised:
            mover.delete_permanently(
                "m1", graph_tests._LOGGER, sleep=mock.MagicMock()
            )
        assert "Mail.ReadWrite" not in str(raised.value.description)
        assert session.post.call_count == 1

    def test_throttling_is_retried_after_the_wait_graph_asks(self) -> None:
        """A 429 during a large cleanup is Exchange pacing the app."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.post.side_effect = [
            mock.MagicMock(
                status_code=429, ok=False, headers={"Retry-After": "7"}
            ),
            mock.MagicMock(status_code=204, ok=True),
        ]
        sleep = mock.MagicMock()
        assert mover.delete_permanently("m1", graph_tests._LOGGER, sleep=sleep)
        sleep.assert_called_once_with(7)
        assert session.post.call_count == 2

    def test_a_retry_after_of_hours_is_capped(self) -> None:
        """A mistaken header must not stall the cleanup for hours."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.post.side_effect = [
            mock.MagicMock(
                status_code=429, ok=False, headers={"Retry-After": "86400"}
            ),
            mock.MagicMock(status_code=204, ok=True),
        ]
        sleep = mock.MagicMock()
        assert mover.delete_permanently("m1", graph_tests._LOGGER, sleep=sleep)
        sleep.assert_called_once_with(300)

    def test_a_server_error_backs_off_without_a_retry_after(self) -> None:
        """Graph's 5xx carry no wait, so the wait doubles."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.post.side_effect = [
            mock.MagicMock(status_code=503, ok=False, headers={}),
            mock.MagicMock(status_code=502, ok=False, headers={}),
            mock.MagicMock(status_code=204, ok=True),
        ]
        sleep = mock.MagicMock()
        assert mover.delete_permanently("m1", graph_tests._LOGGER, sleep=sleep)
        assert [call.args[0] for call in sleep.call_args_list] == [2, 4]

    def test_a_fault_outlasting_every_retry_fails_as_transient(self) -> None:
        """Not a permission problem: the operator should rerun later,
        not go looking at the app's role."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.post.return_value = mock.MagicMock(
            status_code=503, ok=False, headers={}
        )
        sleep = mock.MagicMock()
        with pytest.raises(dagster.Failure, match="transient") as raised:
            mover.delete_permanently("m1", graph_tests._LOGGER, sleep=sleep)
        assert "Mail.ReadWrite" not in str(raised.value.description)
        assert session.post.call_count == _constants.DELETE_MAX_ATTEMPTS
        assert sleep.call_count == _constants.DELETE_MAX_ATTEMPTS - 1


class TestTokenRenewal:
    """Tests that a run outliving its token renews it once."""

    def test_a_401_on_a_read_renews_the_token_and_retries(self) -> None:
        """A cleanup over a large backlog outlives the first token."""
        reader, session = graph_tests._client(_graph.MailReader)
        session.headers = {"Authorization": "Bearer old"}
        session.get.side_effect = [
            self._expired(),
            seko_email_tests._response(
                payload={"value": [{"id": "a1", "name": "x.csv"}]}
            ),
        ]
        with mock.patch.object(
            _graph.MailReader, "_access_token", return_value="new"
        ):
            (attachment,) = reader.list_attachments("m1", graph_tests._LOGGER)
        assert attachment.identifier == "a1"
        assert session.headers["Authorization"] == "Bearer new"

    def test_a_second_401_is_raised(self) -> None:
        """A fresh token refused means the grant is wrong, not stale."""
        reader, session = graph_tests._client(_graph.MailReader)
        session.headers = {}
        session.get.side_effect = [self._expired(), self._expired()]
        with (
            mock.patch.object(
                _graph.MailReader, "_access_token", return_value="new"
            ),
            pytest.raises(requests.HTTPError),
        ):
            reader.list_attachments("m1", graph_tests._LOGGER)

    def test_a_refused_renewal_is_not_a_content_failure(self) -> None:
        """SEKO raises `dagster.Failure` for it, which a fetch would take
        for the attachment's fault; it is raised as its own type."""
        reader, session = graph_tests._client(_graph.MailReader)
        session.headers = {}
        session.get.return_value = self._expired()
        with (
            mock.patch.object(
                requests,
                "post",
                return_value=mock.MagicMock(status_code=503, ok=False),
            ),
            pytest.raises(_graph.TokenRenewalError, match="503") as raised,
        ):
            reader.list_attachments("m1", graph_tests._LOGGER)
        assert not isinstance(raised.value, dagster.Failure)
        assert isinstance(raised.value.__cause__, dagster.Failure)

    def test_a_401_on_the_move_renews_the_token_and_retries(self) -> None:
        """The cleanup's one write survives an expired token too."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.headers = {}
        session.post.side_effect = [
            mock.MagicMock(status_code=401, ok=False),
            mock.MagicMock(status_code=204, ok=True),
        ]
        with mock.patch.object(
            _graph.MailMover, "_access_token", return_value="new"
        ):
            assert mover.delete_permanently("m1", graph_tests._LOGGER)
        assert session.post.call_count == 2
        assert session.headers["Authorization"] == "Bearer new"

    def test_a_token_expiring_during_a_move_back_off_is_renewed(
        self,
    ) -> None:
        """A long `Retry-After` can outlast the token, so the retried
        delete renews it too rather than blaming the app's role."""
        mover, session = graph_tests._client(_graph.MailMover)
        session.headers = {}
        session.post.side_effect = [
            mock.MagicMock(
                status_code=429, ok=False, headers={"Retry-After": "7"}
            ),
            mock.MagicMock(status_code=401, ok=False),
            mock.MagicMock(status_code=204, ok=True),
        ]
        sleep = mock.MagicMock()
        with mock.patch.object(
            _graph.MailMover, "_access_token", return_value="new"
        ):
            assert mover.delete_permanently(
                "m1", graph_tests._LOGGER, sleep=sleep
            )
        assert session.post.call_count == 3
        assert session.headers["Authorization"] == "Bearer new"
        sleep.assert_called_once_with(7)

    def test_a_401_on_a_download_renews_the_token_and_retries(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A fetch run queued behind a long backlog can outlive the
        token it set up with; the `$value` GET renews it like a read."""
        reader, session = graph_tests._client(_graph.MailReader)
        session.headers = {"Authorization": "Bearer old"}
        expired = self._expired()
        served = seko_email_tests._response()
        served.iter_content.return_value = [b"Pick Slip\nA\n"]
        session.get.side_effect = [expired, served]
        with mock.patch.object(
            _graph.MailReader, "_access_token", return_value="new"
        ):
            path = reader.download_attachment(
                "m1",
                email.Attachment(identifier="a1", name="r.csv", size=0),
                tmp_path,
                graph_tests._LOGGER,
            )
        assert path.read_bytes() == b"Pick Slip\nA\n"
        assert session.get.call_count == 2
        assert session.get.call_args.args[0].endswith("/attachments/a1/$value")
        assert session.headers["Authorization"] == "Bearer new"
        expired.close.assert_called_once()

    def test_a_second_401_on_a_download_is_raised(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Renewed once only: a fresh token refused is a grant fault."""
        reader, session = graph_tests._client(_graph.MailReader)
        session.headers = {}
        session.get.side_effect = [self._expired(), self._expired()]
        with (
            mock.patch.object(
                _graph.MailReader, "_access_token", return_value="new"
            ),
            pytest.raises(requests.HTTPError),
        ):
            reader.download_attachment(
                "m1",
                email.Attachment(identifier="a1", name="r.csv", size=0),
                tmp_path,
                graph_tests._LOGGER,
            )
        assert session.get.call_count == 2

    @staticmethod
    def _expired() -> mock.MagicMock:
        """A GET response Graph sends for an expired token."""
        response = seko_email_tests._response(payload={})
        response.status_code = 401
        response.raise_for_status.side_effect = requests.HTTPError(
            response=response
        )
        return response
