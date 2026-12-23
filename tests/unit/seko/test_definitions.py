"""Tests for the mailbox sensor.

The mailbox is shared with unrelated feeds and with another company's
invoices, and the same invoice can arrive twice. These tests cover what
the sensor must and must not turn into work.
"""

import datetime
import pathlib
import zipfile
from typing import Optional
from unittest import mock

import pytest
from requests import HTTPError

import dagster
from sharkninja.seko import _constants, definitions, email
from sharkninja.seko.assets import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_UTC = datetime.timezone.utc


def _attachment(name: str, identifier: str = "att-1") -> email.Attachment:
    """One attachment as Graph would describe it."""
    return email.Attachment(identifier=identifier, name=name, size=1024)


def _message(
    sender: str = "corp.billing@sekologistics.com",
    recipients: tuple[str, ...] = (_constants.ALIAS,),
    attachments: tuple[email.Attachment, ...] = (),
    received_at: Optional[datetime.datetime] = None,
    subject: str = "Invoice",
) -> email.Message:
    """One message as Graph would describe it."""
    return email.Message(
        identifier="msg-1",
        received_at=received_at or datetime.datetime(2026, 9, 8, tzinfo=_UTC),
        subject=subject,
        sender=sender,
        recipients=recipients,
        attachments=attachments,
    )


def _run_sensor(messages: list[email.Message]) -> dagster.SensorResult:
    """The sensor's result for a mailbox holding these messages."""
    resource = mock.MagicMock(spec=email.Resource)
    resource.list_messages.return_value = messages
    result = definitions.evaluate_tick(
        dagster.build_sensor_context(cursor=None), resource
    )
    assert isinstance(result, dagster.SensorResult)
    return result


class TestWhichMailQualifies:
    """Tests the two conditions a message has to meet."""

    def test_requests_a_run_for_a_us_invoice(self) -> None:
        """The ordinary case: right sender, right alias, one workbook."""
        result = _run_sensor(
            [_message(attachments=(_attachment("SEK202637-SHA 09-08.xls"),))]
        )
        assert len(result.run_requests or []) == 1

    def test_ignores_mail_from_another_sender(self) -> None:
        """The mailbox also receives DPD, Meltwater and internal mail."""
        result = _run_sensor(
            [
                _message(
                    sender="credit@dpd.co.uk",
                    attachments=(_attachment("invoice.xls"),),
                )
            ]
        )
        assert not result.run_requests

    def test_ignores_mail_that_does_not_carry_the_alias(self) -> None:
        """A carrier writes to several SharkNinja addresses; only mail
        to the invoice alias is ours to ingest."""
        result = _run_sensor(
            [
                _message(
                    recipients=("someone.else@sharkninja.com",),
                    attachments=(_attachment("SEK202637-SHA.xls"),),
                )
            ]
        )
        assert not result.run_requests

    def test_accepts_the_alias_when_it_is_only_copied(self) -> None:
        """Several Canadian messages put the alias in Cc, not To."""
        result = _run_sensor(
            [
                _message(
                    sender="salenas@nafreightgroup.com",
                    recipients=("ap@sharkninja.com", _constants.ALIAS),
                    attachments=(_attachment("INVOICE - 00205272.xlsx"),),
                )
            ]
        )
        requests = result.run_requests or []
        assert len(requests) == 1
        assert requests[0].job_name == "seko_ca_shipment_invoice"

    def test_ignores_a_message_with_no_workbook(self) -> None:
        """Three such messages exist; they are normal, not errors."""
        result = _run_sensor(
            [_message(attachments=(_attachment("signature.png"),))]
        )
        assert not result.run_requests


class TestAnotherCompanysInvoices:
    """Tests leaving Shevick Sales Corp's invoices alone."""

    def test_does_not_request_a_run_for_a_foreign_account(self) -> None:
        """They arrive from the same address, to the same alias, and
        name themselves for the account they bill."""
        result = _run_sensor(
            [
                _message(
                    attachments=(
                        _attachment("SEK202628-SHE 07-06 $4,019.03 .xls"),
                    )
                )
            ]
        )
        assert not result.run_requests

    def test_still_requests_our_own(self) -> None:
        """The filter must not catch the invoices it sits next to."""
        result = _run_sensor(
            [
                _message(
                    attachments=(
                        _attachment("SEK202628-SHA 07-06 $17,621.90 .xls"),
                    )
                )
            ]
        )
        assert len(result.run_requests or []) == 1


class TestRepeatedDeliveries:
    """Tests the same invoice arriving more than once."""

    def test_requests_it_once(self) -> None:
        """Three invoices were sent on their own and again inside the
        history archive, under byte-identical names. Keyed on the
        message, both copies would load."""
        name = "SEK202629-SHA 07-13 $12,740.92 .xls"
        result = _run_sensor(
            [
                _message(
                    received_at=datetime.datetime(2026, 7, 13, tzinfo=_UTC),
                    attachments=(_attachment(name, "a"),),
                ),
                _message(
                    received_at=datetime.datetime(2026, 7, 24, tzinfo=_UTC),
                    attachments=(_attachment(name, "b"),),
                ),
            ]
        )
        assert len(result.run_requests or []) == 1

    def test_keeps_the_copy_that_arrived_first(self) -> None:
        """Oldest first, so the invoice sent on its own wins over the
        one repeated inside a later archive."""
        name = "SEK202629-SHA 07-13 $12,740.92 .xls"
        result = _run_sensor(
            [
                _message(
                    received_at=datetime.datetime(2026, 7, 24, tzinfo=_UTC),
                    attachments=(_attachment(name, "later"),),
                ),
                _message(
                    received_at=datetime.datetime(2026, 7, 13, tzinfo=_UTC),
                    attachments=(_attachment(name, "earlier"),),
                ),
            ]
        )
        request = (result.run_requests or [])[0]
        # The attachment actually requested must be the one delivered
        # first. Asserting the region here would pass for either copy.
        assert request.tags[_common.ATTACHMENT_TAG] == "earlier"


class TestArchives:
    """Tests the history archive, which held eight months of invoices."""

    def test_requests_a_run_for_each_workbook_inside(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Filtering to spreadsheets alone would discard 29 invoices."""
        archive = tmp_path / "Manifest-2026.zip"
        with zipfile.ZipFile(archive, "w") as handle:
            handle.writestr("Manifest-2026/Jan/SEK20262-SHA 01-05.xls", "x")
            handle.writestr("Manifest-2026/Jan/SEK20263-SHA 01-12.xls", "x")
            handle.writestr("Manifest-2026/readme.txt", "x")
        resource = mock.MagicMock(spec=email.Resource)
        resource.list_messages.return_value = [
            _message(attachments=(_attachment("Manifest-2026.zip"),))
        ]
        resource.download_attachment.return_value = archive
        result = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=None), resource
        )
        requests = result.run_requests or []
        assert len(requests) == 2
        assert all(
            "seko_archive_member" in request.tags for request in requests
        )


class TestRetryTags:
    """Tests what the sensor stamps on each run."""

    def test_every_run_retries_from_the_beginning(self) -> None:
        """The cursor advances whether or not a run later succeeds, so
        the retries are the only thing covering a transient failure.
        Dagster's default strategy reloads the previous run's outputs,
        which are local paths this run's container does not have."""
        result = _run_sensor(
            [_message(attachments=(_attachment("SEK202637-SHA 09-08.xls"),))]
        )
        requests = result.run_requests or []
        assert requests
        assert all(
            request.tags["dagster/retry_strategy"] == "ALL_STEPS"
            for request in requests
        )


class TestRepeatedExpansion:
    """Tests that the inclusive bound does not re-open an archive."""

    @staticmethod
    def _archive_mail() -> mock.MagicMock:
        """A mailbox holding one message with one real archive."""
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=datetime.datetime(2026, 7, 24, tzinfo=_UTC),
                attachments=(_attachment("Manifest-2026.zip", "zip"),),
            )
        ]

        def _write(
            _message_id: str,
            _attachment: object,
            destination: pathlib.Path,
            _logger: object,
        ) -> pathlib.Path:
            path = destination / "Manifest-2026.zip"
            with zipfile.ZipFile(path, "w") as handle:
                handle.writestr("Jan/SEK20262-SHA 01-05.xls", "x")
            return path

        mail.download_attachment.side_effect = _write
        return mail

    def test_does_not_reopen_the_archive_on_the_next_tick(self) -> None:
        """The bound is inclusive, so the newest message is listed again
        every tick. Opening its archive again would download the
        fifteen-megabyte history archive every five minutes until newer
        mail arrived -- for days, on a weekly cadence."""
        mail = self._archive_mail()
        first = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=None), mail
        )
        assert len(first.run_requests or []) == 1
        downloads = mail.download_attachment.call_count
        assert downloads == 1

        second = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=first.cursor), mail
        )
        assert mail.download_attachment.call_count == downloads
        assert not (second.run_requests or [])

    def test_carries_only_the_archives_at_the_boundary(self) -> None:
        """An archive on older mail is not worth remembering.

        The inclusive bound re-lists only the messages sharing the final
        timestamp, so those are the only ones that could be opened
        twice. Keeping every archive from the whole scan would grow the
        cursor for nothing -- and on a cold start that scan is nine
        months of mail.
        """
        older = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        newer = datetime.datetime(2026, 7, 25, tzinfo=_UTC)
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=older,
                attachments=(_attachment("Old.zip", "zip-old"),),
            ),
            _message(
                received_at=newer,
                attachments=(_attachment("New.zip", "zip-new"),),
            ),
        ]

        def _write(
            _message_id: str,
            _attachment: object,
            destination: pathlib.Path,
            _logger: object,
        ) -> pathlib.Path:
            path = destination / "archive.zip"
            with zipfile.ZipFile(path, "w") as handle:
                handle.writestr("Jan/SEK20262-SHA 01-05.xls", "x")
            return path

        mail.download_attachment.side_effect = _write
        result = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=None), mail
        )
        assert result.cursor is not None
        cursor = definitions._read_cursor(result.cursor)
        assert cursor.since == newer
        assert cursor.expanded == ("zip-new",)

    def test_still_opens_an_archive_arriving_in_the_same_second(
        self,
    ) -> None:
        """A genuinely new message can share a second with the one that
        set the cursor -- the case the inclusive bound exists for. The
        skip is keyed on the attachment, not the timestamp, so the new
        archive is still opened."""
        mail = self._archive_mail()
        first = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=None), mail
        )
        arrived = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        mail.list_messages.return_value = [
            _message(
                received_at=arrived,
                attachments=(_attachment("Manifest-2026.zip", "zip"),),
            ),
            _message(
                received_at=arrived,
                attachments=(_attachment("Later.zip", "zip-new"),),
            ),
        ]
        second = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=first.cursor), mail
        )
        assert len(second.run_requests or []) == 1


class TestCursor:
    """Tests where the next tick reads from."""

    def test_advances_to_the_newest_message(self) -> None:
        """So the following tick reads only what has arrived since."""
        result = _run_sensor(
            [
                _message(
                    received_at=datetime.datetime(2026, 9, 8, tzinfo=_UTC)
                ),
                _message(
                    received_at=datetime.datetime(2026, 9, 17, tzinfo=_UTC)
                ),
            ]
        )
        assert result.cursor is not None
        assert (
            definitions._read_cursor(result.cursor)
            .since.isoformat()
            .startswith("2026-09-17")
        )

    def test_starts_from_the_fixed_date_when_absent(self) -> None:
        """A rolling window would permanently skip anything older than
        itself the first time the sensor was stopped."""
        assert definitions._read_cursor(None).since == (
            _constants.SENSOR_START_DATE
        )

    def test_starts_from_the_fixed_date_when_unreadable(self) -> None:
        """A corrupt cursor must not silently mean "everything since
        now"."""
        assert definitions._read_cursor("not-a-timestamp").since == (
            _constants.SENSOR_START_DATE
        )

    def test_reads_a_cursor_written_before_the_hold_count(self) -> None:
        """A deployment upgrading across this change starts with a bare
        timestamp in its cursor, which must keep its place rather than
        fall back to the start date and re-request every invoice."""
        moment = datetime.datetime(2026, 9, 17, tzinfo=_UTC)
        assert definitions._read_cursor(moment.isoformat()) == (
            moment,
            {},
            (),
            (),
        )


class TestSenderIsAnchored:
    """Tests that a look-alike domain cannot enter the pipeline.

    The alias is checked too, but the sender controls the recipients it
    writes, so the sender address is the only real boundary here.
    """

    @pytest.mark.parametrize(
        "sender",
        [
            "billing@nafreightgroup.com.attacker.net",
            "corp.billing@sekologistics.com.evil.io",
            "nafreightgroup.com@attacker.net",
        ],
    )
    def test_rejects_a_look_alike_domain(self, sender: str) -> None:
        """Anyone can register these and send with valid SPF. A
        substring test accepts all three."""
        assert definitions._region_for(_message(sender=sender)) is None

    @pytest.mark.parametrize(
        "sender",
        ["salenas@nafreightgroup.com", "corp.billing@sekologistics.com"],
    )
    def test_accepts_the_real_carriers(self, sender: str) -> None:
        """NAFF writes from individual mailboxes on its domain, so the
        Canadian rule has to match the domain rather than one address."""
        assert definitions._region_for(_message(sender=sender)) is not None


class TestUnreadableArchive:
    """Tests what a corrupt archive does to the cursor."""

    def test_holds_the_cursor_so_the_archive_is_read_again(self) -> None:
        """An archive that cannot be opened is not a message without
        invoices: twenty-nine are inside it and none has been seen. The
        cursor is a single timestamp and cannot come back, so advancing
        past this message would lose all of them with no run ever having
        failed."""
        arrived = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        # Newer mail in the same tick is what makes this lossy: the
        # cursor is one timestamp, so without holding it back it lands
        # beyond the archive and the archive is never listed again.
        later = datetime.datetime(2026, 7, 25, tzinfo=_UTC)
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=arrived,
                attachments=(_attachment("Manifest-2026.zip", "zip"),),
            ),
            _message(
                received_at=later,
                sender="someone@dpd.example",
                attachments=(),
            ),
        ]
        mail.download_attachment.side_effect = _write_corrupt_archive
        context = dagster.build_sensor_context(cursor=None)
        result = definitions.evaluate_tick(context, mail)
        assert not (result.run_requests or [])
        assert result.cursor is not None
        # Inclusive bound, so a cursor at the archive re-lists it.
        cursor = definitions._read_cursor(result.cursor)
        assert cursor.since <= arrived
        assert cursor.held == {"zip": 1}
        assert cursor.skipped == ()

    def test_gives_up_once_the_archive_has_held_long_enough(self) -> None:
        """A transient Graph failure clears on a retry; a corrupt archive
        never does. Without a bound it would pin the cursor for good,
        re-listing the whole mailbox and re-downloading the archive every
        interval until someone edited the cursor by hand."""
        arrived = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        later = datetime.datetime(2026, 7, 25, tzinfo=_UTC)
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=arrived,
                attachments=(_attachment("Manifest-2026.zip", "zip"),),
            ),
            _message(
                received_at=later,
                sender="someone@dpd.example",
                attachments=(),
            ),
        ]
        mail.download_attachment.side_effect = _write_corrupt_archive
        spent = definitions._write_cursor(
            definitions._Cursor(
                arrived, {"zip": _constants.MAX_ARCHIVE_RETRY_TICKS}
            )
        )
        context = dagster.build_sensor_context(cursor=spent)
        result = definitions.evaluate_tick(context, mail)
        assert result.cursor is not None
        cursor = definitions._read_cursor(result.cursor)
        assert cursor.since > arrived
        assert cursor.held == {}
        # Named, not merely released: the Graph bound is inclusive, so a
        # released cursor sitting on the archive would list it again.
        assert cursor.skipped == ("zip",)

    def test_does_not_reopen_an_archive_it_gave_up_on(self) -> None:
        """The case that made the bound useless. When the corrupt
        archive is the newest message, releasing the cursor onto its own
        timestamp lists it again -- the Graph bound is inclusive -- so
        the sensor expanded it, counted to the limit, gave up, released
        the cursor onto it again, and did that for ever while logging
        that it had stopped. Naming the message is what ends it."""
        arrived = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        mail = mock.MagicMock(spec=email.Resource)
        # The only message, so it is also the newest.
        mail.list_messages.return_value = [
            _message(
                received_at=arrived,
                attachments=(_attachment("Manifest-2026.zip", "zip"),),
            )
        ]
        mail.download_attachment.side_effect = _write_corrupt_archive

        cursor: str | None = None
        for _ in range(_constants.MAX_ARCHIVE_RETRY_TICKS + 1):
            result = definitions.evaluate_tick(
                dagster.build_sensor_context(cursor=cursor), mail
            )
            cursor = result.cursor
        downloads_before = mail.download_attachment.call_count
        assert downloads_before > 0

        # Two further ticks must not open it again.
        for _ in range(2):
            result = definitions.evaluate_tick(
                dagster.build_sensor_context(cursor=cursor), mail
            )
            cursor = result.cursor
        assert mail.download_attachment.call_count == downloads_before
        assert cursor is not None
        assert definitions._read_cursor(cursor).skipped == ("zip",)

    def test_each_archive_gets_its_own_retry_budget(self) -> None:
        """A shared counter would rob the next archive to fail.

        One corrupt archive spending the budget must not mean a
        different archive, failing for the first time on a later tick,
        is abandoned immediately -- likely a transient Graph failure
        that a retry would have cleared, and twenty-nine invoices with
        it.
        """
        arrived = datetime.datetime(2026, 7, 25, tzinfo=_UTC)
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=arrived,
                attachments=(_attachment("Later.zip", "zip"),),
            )
        ]
        mail.download_attachment.side_effect = _write_corrupt_archive
        # An earlier archive has already spent its whole budget.
        spent = definitions._write_cursor(
            definitions._Cursor(
                datetime.datetime(2026, 7, 24, tzinfo=_UTC),
                {"zip-other": _constants.MAX_ARCHIVE_RETRY_TICKS},
            )
        )
        result = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=spent), mail
        )
        assert result.cursor is not None
        cursor = definitions._read_cursor(result.cursor)
        assert cursor.held == {"zip": 1}
        assert cursor.skipped == ()

    def test_records_a_spent_archive_even_while_another_waits(
        self,
    ) -> None:
        """Two corrupt archives sharing a timestamp.

        One has spent its budget, the other has not, so the cursor holds
        at the timestamp they share -- exactly what the inclusive bound
        exists to support. The spent one must still be written down: an
        unnamed archive at the held timestamp is listed again, opened
        again, and starts its count from nought, which is the loop this
        bound was meant to end.
        """
        arrived = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=arrived,
                attachments=(_attachment("Spent.zip", "zip-a"),),
            ),
            _message(
                received_at=arrived,
                attachments=(_attachment("Waiting.zip", "zip-b"),),
            ),
        ]
        mail.download_attachment.side_effect = _write_corrupt_archive
        seeded = definitions._write_cursor(
            definitions._Cursor(
                arrived, {"zip-a": _constants.MAX_ARCHIVE_RETRY_TICKS}
            )
        )
        result = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=seeded), mail
        )
        assert result.cursor is not None
        cursor = definitions._read_cursor(result.cursor)
        assert cursor.skipped == ("zip-a",)
        assert cursor.held == {"zip-b": 1}
        # The cursor stays on the shared timestamp for the waiting one.
        assert cursor.since <= arrived

    def test_a_corrupt_archive_does_not_cost_its_neighbour(self) -> None:
        """A message can carry a workbook and a corrupt archive at once.

        The archive failure used to abort the whole message, discarding
        run requests already produced for the readable attachments -- and
        once the archive was given up on, the message was skipped for
        good, so those invoices were lost with no run ever having
        failed.
        """
        arrived = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=arrived,
                attachments=(
                    _attachment("SEK202637-SHA 09-08.xls", "good"),
                    _attachment("Manifest-2026.zip", "bad-zip"),
                ),
            )
        ]
        mail.download_attachment.side_effect = _write_corrupt_archive
        result = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=None), mail
        )
        requests = result.run_requests or []
        assert [r.tags["seko_invoice_name"] for r in requests] == [
            "SEK202637-SHA 09-08.xls"
        ]
        assert result.cursor is not None
        # Only the archive is held; the workbook beside it went through.
        assert definitions._read_cursor(result.cursor).held == {"bad-zip": 1}

    def test_a_given_up_archive_does_not_cost_its_neighbour(self) -> None:
        """And it stays that way once the archive is abandoned."""
        arrived = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=arrived,
                attachments=(
                    _attachment("SEK202637-SHA 09-08.xls", "good"),
                    _attachment("Manifest-2026.zip", "bad-zip"),
                ),
            )
        ]
        mail.download_attachment.side_effect = _write_corrupt_archive
        seeded = definitions._write_cursor(
            definitions._Cursor(arrived, {}, ("bad-zip",))
        )
        result = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=seeded), mail
        )
        requests = result.run_requests or []
        assert len(requests) == 1
        mail.download_attachment.assert_not_called()

    def test_keeps_every_abandonment_at_the_boundary(self) -> None:
        """Trimming the list is what brings the loop back.

        Drop an abandonment that is still at the inclusive boundary and
        that archive is offered again, retried to exhaustion, and then
        displaces another -- so some unreadable attachment is always
        holding the cursor at that timestamp, which is the state all of
        this exists to prevent.
        """
        arrived = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        many = tuple(f"zip-{n}" for n in range(200))
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=arrived,
                attachments=(_attachment("Manifest.zip", "zip-new"),),
            )
        ]
        mail.download_attachment.side_effect = _write_corrupt_archive
        seeded = definitions._write_cursor(
            definitions._Cursor(
                arrived,
                {"zip-new": _constants.MAX_ARCHIVE_RETRY_TICKS},
                many,
            )
        )
        result = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=seeded), mail
        )
        assert result.cursor is not None
        skipped = definitions._read_cursor(result.cursor).skipped
        assert set(many) <= set(skipped)
        assert "zip-new" in skipped


def _write_corrupt_archive(
    _message_id: str,
    _attachment: object,
    destination: pathlib.Path,
    _logger: object,
) -> pathlib.Path:
    """Stands in for a truncated or re-wrapped download."""
    destination.mkdir(parents=True, exist_ok=True)
    path = destination / "Manifest-2026.zip"
    path.write_bytes(b"not a zip at all")
    return path


class TestArchiveFetchFailures:
    """Tests the ways an archive can refuse to be read besides being corrupt.

    Only `BadZipFile` was ever caught, and the fetch sat outside the
    guard, so a 404, a 403, an oversize attachment or a full disk left
    the tick by raising. A tick that raises writes no cursor and emits
    no run requests, so the failure cost every readable invoice beside
    the archive as well -- and for the oversize case it never cleared.
    """

    @staticmethod
    def _mail_failing_with(error: BaseException) -> mock.MagicMock:
        """A mailbox whose archive fetch fails, beside a good invoice."""
        archived = datetime.datetime(2026, 7, 24, tzinfo=_UTC)
        beside = datetime.datetime(2026, 7, 25, tzinfo=_UTC)
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                received_at=archived,
                attachments=(_attachment("Manifest-2026.zip", "zip"),),
            ),
            _message(
                received_at=beside,
                attachments=(_attachment("SEK202628-SHA.xls", "xls"),),
            ),
        ]
        mail.download_attachment.side_effect = error
        return mail

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(
                HTTPError("404 Client Error: Not Found"),
                id="message_moved_or_deleted",
            ),
            pytest.param(
                HTTPError("403 Client Error: Forbidden"),
                id="mailbox_scope_revoked",
            ),
            pytest.param(
                dagster.Failure("attachment is larger than the ceiling"),
                id="attachment_over_the_ceiling",
            ),
            pytest.param(OSError("No space left on device"), id="disk_full"),
        ],
    )
    def test_the_tick_survives_and_still_requests_the_good_invoice(
        self, error: BaseException
    ) -> None:
        """The archive fails, and the invoice beside it is still run."""
        mail = self._mail_failing_with(error)
        result = definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=None), mail
        )
        names = {
            request.tags[_common.INVOICE_TAG]
            for request in (result.run_requests or [])
        }
        assert names == {"SEK202628-SHA.xls"}
        assert result.cursor is not None

    @pytest.mark.parametrize(
        "error",
        [
            HTTPError("404 Client Error: Not Found"),
            dagster.Failure("attachment is larger than the ceiling"),
        ],
    )
    def test_the_failure_is_bounded_rather_than_forever(
        self, error: BaseException
    ) -> None:
        """The archive is counted against its retry budget, so it is
        given up on rather than offered again on every tick until a
        person intervenes."""
        mail = self._mail_failing_with(error)
        cursor = None
        for _ in range(_constants.MAX_ARCHIVE_RETRY_TICKS + 1):
            result = definitions.evaluate_tick(
                dagster.build_sensor_context(cursor=cursor), mail
            )
            cursor = result.cursor
        assert cursor is not None
        assert definitions._read_cursor(cursor).skipped == ("zip",)


class TestOneMessageCarryingSeveralInvoices:
    """Tests a single mail with more than one workbook attached.

    A carrier catching up after a missed week sends the invoices
    together. The archive case is covered above; this is the plainer
    one, two spreadsheets on the same message, and it is the shape that
    puts two runs of the same region in flight at once.
    """

    @staticmethod
    def _tick() -> dagster.SensorResult:
        mail = mock.MagicMock(spec=email.Resource)
        mail.list_messages.return_value = [
            _message(
                attachments=(
                    _attachment("SEK202628-SHA 07-06 $17,621.90 .xls"),
                    _attachment("SEK202629-SHA 07-13 $12,740.92 .xls"),
                )
            )
        ]
        return definitions.evaluate_tick(
            dagster.build_sensor_context(cursor=None), mail
        )

    def test_each_workbook_gets_its_own_run(self) -> None:
        """Two attachments, two runs -- not one run for the message."""
        requests = self._tick().run_requests or []
        assert len(requests) == 2
        names = {r.tags[_common.INVOICE_TAG] for r in requests}
        assert names == {
            "SEK202628-SHA 07-06 $17,621.90 .xls",
            "SEK202629-SHA 07-13 $12,740.92 .xls",
        }

    def test_the_runs_are_keyed_apart(self) -> None:
        """One run key each, so Dagster does not fold them into one."""
        requests = self._tick().run_requests or []
        assert len({r.run_key for r in requests}) == 2

    def test_neither_run_can_reach_the_other_s_files(self) -> None:
        """The pair that would have collided before the fix.

        Both runs belong to the same region and start together, so they
        are the case that broke production: whatever paths they derive
        must not overlap, whichever run ids Dagster assigns them.
        """
        requests = self._tick().run_requests or []
        paths = set()
        for run_id, request in zip(("run-one", "run-two"), requests):
            run = mock.MagicMock(spec=dagster.DagsterRun)
            run.run_id = run_id
            run.tags = dict(request.tags)
            paths.add(_common.workbook_path_for(run))
            paths.add(_common.gzipped_path_for(run))
        assert len(paths) == 4
