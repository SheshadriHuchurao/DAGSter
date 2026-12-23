"""Tests the Graph reader. Every deployment reads the shared mailbox, so
the reader must not write."""

import copy
import datetime
import itertools
import urllib.parse
from collections.abc import Callable
from typing import Any, Final, Optional, TypeVar
from unittest import mock

import pytest

import dagster
from sharkninja.vendor_email import _constants, _graph, _matching
from tests.unit.seko import test_email as seko_email_tests
from tests.unit.vendor_email import _helpers

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_CREDENTIALS: Final = {
    "mailbox": "smarketing@sharkninja.com",
    "tenant_id": "tenant",
    "client_id": "client",
    "client_secret": "secret",
}
_SINCE: Final = datetime.datetime(2026, 10, 26, tzinfo=datetime.timezone.utc)
_LOGGER: Final = mock.MagicMock()

_Client = TypeVar("_Client", bound=_graph.MailReader)


class TestListing:
    """Tests the one listing call the sensor and census make."""

    def test_asks_for_the_routing_fields_oldest_first(self) -> None:
        """Ascending order is what lets a capped tick resume from the
        last message it read."""
        reader, session = _client(_graph.MailReader)
        listed = _mailbox(session)
        reader.list_deliveries(_SINCE, _LOGGER)
        assert len(listed) == 1
        url = listed[0]
        assert "/users/smarketing%40sharkninja.com/messages?" in url
        for fragment in (
            "parentFolderId+eq+%27inbox-id%27",
            "internetMessageHeaders",
            "lastModifiedDateTime+asc",
            "internetMessageId",
            "isInline",
            "2026-10-26T00%3A00%3A00Z",
        ):
            assert fragment in url
        assert "contentBytes" not in url

    def test_reads_every_attachment_when_graph_pages_the_expansion(
        self,
    ) -> None:
        """A file past the first expanded page must still route."""
        reader, session = _client(_graph.MailReader)
        listed = _mailbox(
            session,
            {
                "value": [
                    _payload(
                        **{
                            "attachments@odata.nextLink": (
                                "https://graph.example/a2"
                            )
                        }
                    )
                ]
            },
            {
                "value": [
                    {"id": "a1", "name": "x.csv"},
                    {"id": "a2", "name": "y.csv"},
                ]
            },
        )
        page = reader.list_deliveries(_SINCE, _LOGGER)
        assert [a.identifier for a in page.messages[0].attachments] == [
            "a1",
            "a2",
        ]
        assert "/messages/m1/attachments?" in listed[1]

    def test_a_message_read_again_keeps_its_newer_version(self) -> None:
        """An attachment added between two pages must still route."""
        reader, session = _client(_graph.MailReader)
        second = _payload("m1")["attachments"][0] | {"id": "a2"}
        _mailbox(
            session,
            {
                "value": [_payload("m1")],
                "@odata.nextLink": "https://graph.example/next1",
            },
            {
                "value": [
                    _payload(
                        "m1",
                        lastModifiedDateTime="2026-10-09T08:00:05Z",
                        attachments=[_payload()["attachments"][0], second],
                    )
                ]
            },
        )
        page = reader.list_deliveries(
            datetime.datetime(
                2026, 10, 9, 7, 59, tzinfo=datetime.timezone.utc
            ),
            _LOGGER,
        )
        assert len(page.messages) == 1
        assert [a.identifier for a in page.messages[0].attachments] == [
            "a1",
            "a2",
        ]

    def test_stops_paging_once_the_limit_is_reached(self) -> None:
        """A first tick on a busy mailbox must stay inside 60 seconds."""
        reader, session = _client(_graph.MailReader)
        listed = _mailbox(
            session,
            {
                "value": [_payload("m1"), _payload("m2")],
                "@odata.nextLink": "https://graph.example/next1",
            },
            {"value": [_payload("m3")]},
        )
        page = reader.list_deliveries(_SINCE, _LOGGER, limit=2)
        assert [m.identifier for m in page.messages] == ["m1", "m2"]
        assert page.truncated
        assert len(listed) == 1

    def test_stops_paging_once_the_time_budget_is_spent(self) -> None:
        """Throttled requests must not take a tick past the daemon's 60
        seconds, which would save no cursor."""
        reader, session = _client(_graph.MailReader)
        listed = _mailbox(
            session,
            {
                "value": [
                    _payload("m1", lastModifiedDateTime="2026-10-26T00:00:05Z")
                ],
                "@odata.nextLink": "https://graph.example/next1",
            },
            {"value": [_payload("m2")]},
        )
        # Set at the start, checked before the first page, then spent.
        clock = itertools.chain(
            [0.0, 0.0], itertools.repeat(_constants.LISTING_BUDGET_SECONDS)
        )
        with mock.patch.object(_graph.time, "monotonic", lambda: next(clock)):
            page = reader.list_deliveries(_SINCE, _LOGGER)
        assert [m.identifier for m in page.messages] == ["m1"]
        assert page.truncated
        assert len(listed) == 1

    def test_a_second_the_budget_leaves_unchecked_is_unsettled(
        self,
    ) -> None:
        """A tick out of time skips the re-reads of an offset-paged second
        and lists that second again next tick."""
        second = datetime.datetime(
            2026, 10, 9, 8, tzinfo=datetime.timezone.utc
        )
        reader, session = _client(_graph.MailReader)
        listed = _mailbox(
            session,
            {
                "value": [_payload("m1"), _payload("m2")],
                "@odata.nextLink": "https://graph.example/next1",
            },
            {"value": [_payload("m3")]},
        )
        # Spent only after both pages are read.
        clock = itertools.chain(
            [0.0, 0.0, 0.0],
            itertools.repeat(_constants.LISTING_BUDGET_SECONDS),
        )
        with mock.patch.object(_graph.time, "monotonic", lambda: next(clock)):
            page = reader.list_deliveries(second, _LOGGER)
        assert [m.identifier for m in page.messages] == ["m1", "m2", "m3"]
        assert page.unsettled == second
        # The two pages only: no re-reads of the second.
        assert len(listed) == 2

    def test_pages_past_the_limit_until_the_start_second_ends(self) -> None:
        """A bulk move can give a page of mail one second. The next listing
        must start later, or it would read the same page again."""
        reader, session = _client(_graph.MailReader)
        start = "2026-10-09T08:00:00Z"
        _mailbox(
            session,
            {
                "value": [_payload("m1"), _payload("m2")],
                "@odata.nextLink": "https://graph.example/next1",
            },
            {
                "value": [_payload("m3")],
                "@odata.nextLink": "https://graph.example/next2",
            },
            {
                "value": [
                    _payload("m4", lastModifiedDateTime="2026-10-09T08:00:05Z")
                ],
                "@odata.nextLink": "https://graph.example/next3",
            },
        )
        page = reader.list_deliveries(
            datetime.datetime.fromisoformat(start.replace("Z", "+00:00")),
            _LOGGER,
            limit=2,
        )
        assert [m.identifier for m in page.messages] == [
            "m1",
            "m2",
            "m3",
            "m4",
        ]
        assert page.truncated

    def test_a_listing_without_a_next_page_is_complete(self) -> None:
        """Nothing is waiting, so the next tick starts from the bound."""
        reader, session = _client(_graph.MailReader)
        _mailbox(session, {"value": [_payload()]})
        assert not reader.list_deliveries(_SINCE, _LOGGER).truncated

    def test_a_change_between_pages_does_not_skip_a_message(self) -> None:
        """Graph pages by offset. When `m1` changes after page one, offset
        paging skips `m3`, so each page starts at the last change read."""
        reader, session = _client(_graph.MailReader)
        box = {
            f"m{n}": _payload(
                f"m{n}", lastModifiedDateTime=f"2026-10-27T10:0{n}:00Z"
            )
            for n in range(1, 6)
        }

        def get(url: str, **_kwargs: Any) -> mock.MagicMock:
            if "/mailFolders('inbox')?" in url:
                return seko_email_tests._response(payload={"id": "inbox-id"})
            if "/childFolders" in url:
                return seko_email_tests._response(payload={"value": []})
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            since = query["$filter"][0].split()[2]
            skip = int(query.get("$skip", ["0"])[0])
            rows = sorted(
                (
                    m
                    for m in box.values()
                    if m["lastModifiedDateTime"] >= since
                ),
                key=lambda m: str(m["lastModifiedDateTime"]),
            )
            page: dict[str, Any] = {"value": rows[skip : skip + 2]}
            if skip + 2 < len(rows):
                base = url.split("&$skip=")[0]
                page["@odata.nextLink"] = f"{base}&$skip={skip + 2}"
            box["m1"] = {
                **box["m1"],
                "lastModifiedDateTime": "2026-10-27T10:09:00Z",
            }
            return seko_email_tests._response(payload=copy.deepcopy(page))

        session.get.side_effect = get
        with mock.patch.object(_constants, "MESSAGE_PAGE_SIZE", 2):
            page = reader.list_deliveries(_SINCE, _LOGGER)
        # `m1` is read again at its newer version, so it sorts last.
        assert [m.identifier for m in page.messages] == [
            "m2",
            "m3",
            "m4",
            "m5",
            "m1",
        ]

    def test_a_change_within_one_second_does_not_skip_a_message(
        self,
    ) -> None:
        """Five messages share a second, read only by offset paging. `m1`
        changes after page one, shifting `m3` past the offset: reread it."""
        reader, session = _client(_graph.MailReader)
        tied = "2026-10-09T10:00:00Z"
        box = {
            f"m{n}": _payload(f"m{n}", lastModifiedDateTime=tied)
            for n in range(1, 6)
        }

        def get(url: str, **_kwargs: Any) -> mock.MagicMock:
            if "/mailFolders('inbox')?" in url:
                return seko_email_tests._response(payload={"id": "inbox-id"})
            if "/childFolders" in url:
                return seko_email_tests._response(payload={"value": []})
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            words = query["$filter"][0].split()
            since = words[2]
            before = (
                words[6]
                if words[4:6] == ["lastModifiedDateTime", "lt"]
                else "~"
            )
            skip = int(query.get("$skip", ["0"])[0])
            rows = sorted(
                (
                    m
                    for m in box.values()
                    if since <= m["lastModifiedDateTime"] < before
                ),
                key=lambda m: str(m["lastModifiedDateTime"]),
            )
            page: dict[str, Any] = {"value": rows[skip : skip + 2]}
            if skip + 2 < len(rows):
                base = url.split("&$skip=")[0]
                page["@odata.nextLink"] = f"{base}&$skip={skip + 2}"
            box["m1"] = {
                **box["m1"],
                "lastModifiedDateTime": "2026-10-09T10:09:00Z",
            }
            return seko_email_tests._response(payload=copy.deepcopy(page))

        session.get.side_effect = get
        with mock.patch.object(_constants, "MESSAGE_PAGE_SIZE", 2):
            page = reader.list_deliveries(
                datetime.datetime.fromisoformat(tied.replace("Z", "+00:00")),
                _LOGGER,
            )
        assert sorted(m.identifier for m in page.messages) == [
            "m1",
            "m2",
            "m3",
            "m4",
            "m5",
        ]
        assert not page.truncated

    def test_changes_during_both_reads_of_a_second_skip_nothing(
        self,
    ) -> None:
        """`m1` changes during the listing and `m2`, `m3` during the first
        re-read, so `m5` is missed twice. Reads repeat until two agree."""
        tied = "2026-10-09T10:00:00Z"
        box = {
            f"m{n}": _payload(f"m{n}", lastModifiedDateTime=tied)
            for n in range(1, 8)
        }
        box["m8"] = _payload("m8", lastModifiedDateTime="2026-10-10T10:00:00Z")
        later = "2026-10-11T10:00:00Z"

        def change(served: list[str], within: bool) -> None:
            if not within and served == ["m3", "m4"]:
                box["m1"]["lastModifiedDateTime"] = later
            if within and served == ["m2", "m3"]:
                for name in ("m2", "m3"):
                    box[name]["lastModifiedDateTime"] = later

        page = _list_tied(box, change, tied)
        assert sorted(m.identifier for m in page.messages) == [
            f"m{n}" for n in range(1, 9)
        ]
        assert page.unsettled is None

    def test_a_change_that_keeps_its_second_is_not_an_agreement(
        self,
    ) -> None:
        """A change within the second can reorder the pages without moving
        any message out, so reads compare versions, not identifiers."""
        tied = "2026-10-09T10:00:00Z"
        box = {
            f"m{n}": _payload(f"m{n}", lastModifiedDateTime=tied)
            for n in range(1, 6)
        }
        versions = iter(range(1, 100))

        def change(served: list[str], within: bool) -> None:
            if within and served[:1] == ["m1"]:
                box["m1"]["changeKey"] = f"v{next(versions)}"

        page = _list_tied(box, change, tied)
        assert page.unsettled == datetime.datetime(
            2026, 10, 9, 10, tzinfo=datetime.timezone.utc
        )

    def test_a_second_that_never_settles_is_where_the_next_listing_starts(
        self,
    ) -> None:
        """A message changes during every read of the second, so no two
        reads agree."""
        tied = "2026-10-09T10:00:00Z"
        box = {
            f"m{n:02}": _payload(f"m{n:02}", lastModifiedDateTime=tied)
            for n in range(1, 21)
        }

        def change(served: list[str], within: bool) -> None:
            if within and served:
                box[served[0]]["lastModifiedDateTime"] = "2026-10-11T10:00:00Z"

        page = _list_tied(box, change, tied)
        assert page.unsettled == datetime.datetime(
            2026, 10, 9, 10, tzinfo=datetime.timezone.utc
        )

    def test_reads_to_and_cc_lower_cased_with_attachment_flags(self) -> None:
        """Matching is case-insensitive and spans To and Cc."""
        reader, session = _client(_graph.MailReader)
        _mailbox(session, {"value": [_payload()]})
        (message,) = reader.list_deliveries(_SINCE, _LOGGER).messages
        assert message.sender == "reports@acme.example"
        assert message.recipients == (
            "smarketing+unis@sharkninja.com",
            "ops@acme.example",
        )
        assert message.internet_message_id == "<m1@acme.example>"
        assert message.received_at == datetime.datetime(
            2026, 10, 7, 10, 33, 44, tzinfo=datetime.timezone.utc
        )
        assert message.modified_at == datetime.datetime(
            2026, 10, 9, 8, tzinfo=datetime.timezone.utc
        )
        (attachment,) = message.attachments
        assert (
            attachment.clean_name,
            attachment.content_type,
            attachment.is_inline,
            attachment.is_file,
        ) == ("Pick Slip.xlsx", "application/vnd.ms-excel", False, True)

    @pytest.mark.parametrize(
        ("headers", "failed"),
        [
            ([], False),
            (
                [
                    {
                        "name": "Authentication-Results",
                        "value": "spf=pass; dmarc=fail action=none; "
                        "compauth=softpass reason=201",
                    }
                ],
                False,
            ),
            (
                [
                    {
                        "name": "Authentication-Results",
                        "value": "spf=pass; dmarc=pass; compauth=pass",
                    },
                    {
                        "name": "authentication-results",
                        "value": "dmarc=fail; compauth=fail reason=000",
                    },
                ],
                True,
            ),
            ([{"name": "X-Note", "value": "compauth=fail"}], False),
        ],
    )
    def test_reads_exchanges_spoof_verdict(
        self, headers: list[dict[str, str]], failed: bool
    ) -> None:
        """Only an explicit compauth=fail, in an Authentication-Results
        header, marks a message; a sender cannot remove Exchange's."""
        reader, session = _client(_graph.MailReader)
        _mailbox(
            session, {"value": [_payload(internetMessageHeaders=headers)]}
        )
        (message,) = reader.list_deliveries(_SINCE, _LOGGER).messages
        assert message.authentication_failed is failed

    def test_an_attached_message_is_not_a_file(self) -> None:
        """A forwarded `.msg` arrives as an item attachment."""
        reader, session = _client(_graph.MailReader)
        item = {
            "@odata.type": "#microsoft.graph.itemAttachment",
            "id": "a2",
            "name": "Fwd: report",
            "size": 1,
            "isInline": False,
        }
        _mailbox(session, {"value": [_payload(attachments=[item])]})
        (message,) = reader.list_deliveries(_SINCE, _LOGGER).messages
        assert not message.attachments[0].is_file


class TestInboxSubfolders:
    """Tests that mail rules filing vendor mail under the Inbox are
    followed, and that Junk Email and Deleted Items never are."""

    _TREE: Final[dict[str, list[dict[str, Any]]]] = {
        "inbox-id": [
            {
                "value": [
                    {"id": "pickslips-id", "childFolderCount": 0},
                    {"id": "amazon-id", "childFolderCount": 1},
                ],
                "@odata.nextLink": "https://graph.example/f/next",
            },
            {"value": [{"id": "impact-id", "childFolderCount": 0}]},
        ],
        "amazon-id": [{"value": [{"id": "amazon/eu", "childFolderCount": 0}]}],
    }

    def test_finds_every_folder_under_the_inbox_across_pages(self) -> None:
        """A second page of children, and a grandchild, are both read."""
        reader, session = _client(_graph.MailReader)
        _mailbox(session, children=copy.deepcopy(self._TREE))
        assert sorted(reader.inbox_folder_ids(_LOGGER)) == sorted(
            ["inbox-id", "pickslips-id", "amazon-id", "impact-id", "amazon/eu"]
        )
        urls = [call.args[0] for call in session.get.call_args_list]
        assert "https://graph.example/f/next" in urls
        assert any("/mailFolders/amazon-id/childFolders" in u for u in urls)
        # A folder Graph says has no children costs no request.
        assert not any("/mailFolders/pickslips-id/" in u for u in urls)
        session.post.assert_not_called()

    def test_the_listing_filters_to_the_inbox_tree(self) -> None:
        """One ascending listing across every folder keeps one cursor."""
        reader, session = _client(_graph.MailReader)
        listed = _mailbox(session, children=copy.deepcopy(self._TREE))
        reader.list_deliveries(_SINCE, _LOGGER)
        assert len(listed) == 1
        url = listed[0]
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        (where,) = query["$filter"]
        assert where.startswith(
            "lastModifiedDateTime ge 2026-10-26T00:00:00Z and "
            "receivedDateTime ge 2026-10-26T00:00:00Z and ("
        )
        for folder in ("inbox-id", "pickslips-id", "impact-id", "amazon/eu"):
            assert f"parentFolderId eq '{folder}'" in where
        assert "junkemail" not in where and "deleteditems" not in where

    def test_mail_in_a_subfolder_routes_and_junk_or_deleted_does_not(
        self,
    ) -> None:
        """`Inbox/Pickslips` mail loads; Junk and Deleted Items are never
        routed, even if Graph returned them."""
        reader, session = _client(_graph.MailReader)
        _mailbox(
            session,
            {
                "value": [
                    _payload("filed", parentFolderId="pickslips-id"),
                    _payload("junk", parentFolderId="junk-id"),
                    _payload("deleted", parentFolderId="deleted-id"),
                ]
            },
            children=copy.deepcopy(self._TREE),
        )
        page = reader.list_deliveries(_SINCE, _LOGGER)
        assert [m.identifier for m in page.messages] == ["filed"]
        feed = _helpers.feed(
            aliases=("smarketing+unis@sharkninja.com",),
            attachment_globs=("pick slip.xlsx",),
        )
        (message,) = page.messages
        decision = _matching.decide(message, message.attachments[0], (feed,))
        assert decision.action == "load"

    def test_lists_one_messages_attachments_with_a_get(self) -> None:
        """Cleanup re-reads a message's attachments before moving it."""
        reader, session = _client(_graph.MailReader)
        session.get.return_value = seko_email_tests._response(
            payload={
                "value": [{"id": "a1", "name": "x.csv", "isInline": True}]
            }
        )
        (attachment,) = reader.list_attachments("m/1=", _LOGGER)
        assert attachment.is_inline
        assert (
            "/messages/m%2F1%3D/attachments" in session.get.call_args.args[0]
        )
        session.post.assert_not_called()

    def test_reads_one_attachments_reported_size(self) -> None:
        """The fetch checks its download against this size."""
        reader, session = _client(_graph.MailReader)
        session.get.return_value = seko_email_tests._response(
            payload={"size": 27_846_998}
        )
        assert reader.attachment_size("m/1=", "a/1=", _LOGGER) == 27_846_998
        assert (
            "/messages/m%2F1%3D/attachments/a%2F1%3D?%24select=size"
            in session.get.call_args.args[0]
        )

    def test_an_attached_messages_size_is_not_reported(self) -> None:
        """Its `size` is not its MIME length, so no truncation check."""
        reader, session = _client(_graph.MailReader)
        session.get.return_value = seko_email_tests._response(
            payload={
                "@odata.type": "#microsoft.graph.itemAttachment",
                "size": 52_432,
            }
        )
        assert reader.attachment_size("m", "a", _LOGGER) == 0

    def test_follows_every_page_of_a_messages_attachments(self) -> None:
        """Cleanup must not see only the first page."""
        reader, session = _client(_graph.MailReader)
        session.get.side_effect = [
            seko_email_tests._response(
                payload={
                    "value": [{"id": "a1", "name": "x.csv"}],
                    "@odata.nextLink": "https://graph.example/next1",
                }
            ),
            seko_email_tests._response(
                payload={"value": [{"id": "a2", "name": "y.csv"}]}
            ),
        ]
        attachments = reader.list_attachments("m1", _LOGGER)
        assert [a.identifier for a in attachments] == ["a1", "a2"]
        assert session.get.call_args.args[0] == "https://graph.example/next1"
        session.post.assert_not_called()


class TestImmutableIdentifiers:
    """Tests that a message keeps its identifier when it moves, so the
    run key and the cleanup's manifest lookup still find it."""

    @pytest.mark.parametrize("kind", [_graph.MailReader, _graph.MailMover])
    def test_every_request_asks_for_immutable_identifiers(
        self, kind: type[_graph.MailReader]
    ) -> None:
        """The listing, the attachment fetch and the move all go through
        the one session, which carries the header."""
        client = kind(**_CREDENTIALS)
        with mock.patch.object(kind, "_access_token", return_value="token"):
            client.setup_for_execution(dagster.build_init_resource_context())
        assert client._session.headers["Prefer"] == 'IdType="ImmutableId"'


class TestReadOnly:
    """Tests that the sensor's client has no way to change the mailbox."""

    def test_the_reader_has_no_writing_method(self) -> None:
        """Branch deployments run the sensor against the same mailbox."""
        writers = [
            name
            for name in dir(_graph.MailReader)
            if name.startswith(("move", "delete", "post", "patch", "send"))
        ]
        assert not writers


def _client(kind: type[_Client]) -> tuple[_Client, mock.MagicMock]:
    """A client whose HTTP session stands in for Graph."""
    client = kind(**_CREDENTIALS)
    client._session = session = mock.MagicMock()
    return client, session


def _payload(identifier: str = "m1", **fields: Any) -> dict[str, Any]:
    """One message as Graph's listing returns it."""
    payload: dict[str, Any] = {
        "id": identifier,
        "internetMessageId": f"<{identifier}@acme.example>",
        "receivedDateTime": "2026-10-07T10:33:44Z",
        "lastModifiedDateTime": "2026-10-09T08:00:00Z",
        "subject": "Pick slips",
        "from": {"emailAddress": {"address": "Reports@ACME.example"}},
        "toRecipients": [
            {"emailAddress": {"address": "SMarketing+UNIS@SharkNinja.com"}}
        ],
        "ccRecipients": [{"emailAddress": {"address": "ops@acme.example"}}],
        "parentFolderId": "inbox-id",
        "attachments": [
            {
                "@odata.type": "#microsoft.graph.fileAttachment",
                "id": "a1",
                "name": " Pick Slip.xlsx ",
                "size": 10,
                "contentType": "Application/Vnd.Ms-Excel",
                "isInline": False,
            }
        ],
    }
    payload.update(fields)
    return payload


def _mailbox(
    session: mock.MagicMock,
    *pages: dict[str, Any],
    children: Optional[dict[str, list[dict[str, Any]]]] = None,
) -> list[str]:
    """Graph as the session sees it: the Inbox, child folders by parent id,
    then these message pages. Returns the message-listing URLs."""
    tree = children or {}
    queue = list(pages)
    listed: list[str] = []

    def get(url: str, **_kwargs: Any) -> mock.MagicMock:
        if "/mailFolders('inbox')?" in url:
            return seko_email_tests._response(payload={"id": "inbox-id"})
        if "/childFolders" in url or url.startswith("https://graph.example/f"):
            key = (
                url
                if url in tree
                else next(
                    (
                        k
                        for k in tree
                        if f"/mailFolders/{urllib.parse.quote(k, safe='')}/"
                        in url
                    ),
                    url,
                )
            )
            folder_pages = tree.get(key) or [{"value": []}]
            served = folder_pages.pop(0)
            if "@odata.nextLink" in served:
                tree[served["@odata.nextLink"]] = folder_pages
            return seko_email_tests._response(payload=served)
        listed.append(url)
        return seko_email_tests._response(
            payload=queue.pop(0) if queue else {"value": []}
        )

    session.get.side_effect = get
    return listed


def _list_tied(
    box: dict[str, dict[str, Any]],
    change: Callable[[list[str], bool], None],
    start: str,
) -> _graph.Page:
    """A listing over `box`, two per offset page. `change` sees each
    page's names and whether it read one second."""
    reader, session = _client(_graph.MailReader)

    def get(url: str, **_kwargs: Any) -> mock.MagicMock:
        if "/mailFolders('inbox')?" in url:
            return seko_email_tests._response(payload={"id": "inbox-id"})
        if "/childFolders" in url:
            return seko_email_tests._response(payload={"value": []})
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        words = query["$filter"][0].split()
        within = words[4:6] == ["lastModifiedDateTime", "lt"]
        before = words[6] if within else "~"
        skip = int(query.get("$skip", ["0"])[0])
        rows = sorted(
            (
                m
                for m in box.values()
                if words[2] <= m["lastModifiedDateTime"] < before
            ),
            key=lambda m: str(m["lastModifiedDateTime"]),
        )
        page: dict[str, Any] = {"value": copy.deepcopy(rows[skip : skip + 2])}
        if skip + 2 < len(rows):
            page["@odata.nextLink"] = (
                f"{url.split('&$skip=')[0]}&$skip={skip + 2}"
            )
        change([str(m["id"]) for m in page["value"]], within)
        return seko_email_tests._response(payload=page)

    session.get.side_effect = get
    with mock.patch.object(_constants, "MESSAGE_PAGE_SIZE", 2):
        return reader.list_deliveries(
            datetime.datetime.fromisoformat(start.replace("Z", "+00:00")),
            _LOGGER,
        )
