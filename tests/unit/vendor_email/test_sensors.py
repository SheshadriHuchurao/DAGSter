"""Tests what the sensor tick turns into runs, and what it never does."""

import datetime
import json
from collections.abc import Iterator
from typing import Final, Optional
from unittest import mock

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.vendor_email import _constants, _graph, _storage, sensors
from tests.unit.vendor_email import _helpers

_FEED: Final = _helpers.feed()
_TARGETS: Final = sensors.Targets(
    {"acme_pickslip": "vendor_email_acme_pickslip"}, "vendor_email_quarantine"
)


@pytest.fixture(autouse=True)
def _start_before_the_fixtures() -> Iterator[None]:
    """The fixtures' mail predates the production start date."""
    with mock.patch.object(
        _constants,
        "SENSOR_START_DATE",
        datetime.datetime(2026, 10, 1, tzinfo=datetime.timezone.utc),
    ):
        yield


def _tick(
    messages: list[_graph.Message],
    cursor: Optional[str] = None,
    truncated: bool = False,
) -> tuple[dagster.SensorResult, mock.MagicMock]:
    """One tick over a mailbox holding these messages."""
    reader = mock.MagicMock(spec=_graph.MailReader)
    reader.list_deliveries.return_value = _graph.Page(
        tuple(messages), truncated
    )
    result = sensors.evaluate_tick(
        dagster.build_sensor_context(cursor=cursor), reader, (_FEED,), _TARGETS
    )
    return result, reader


class TestRequests:
    """Tests the runs a tick requests."""

    def test_one_partitioned_run_per_delivery(self) -> None:
        """The run carries its delivery and resumes from failure."""
        result, _ = _tick([_helpers.message()])
        (request,) = result.run_requests or []
        key = _storage.delivery_key("msg-1", "att-1")
        assert request.job_name == "vendor_email_acme_pickslip"
        assert request.run_key == f"vm:acme_pickslip:{key}"
        assert request.partition_key == "2026-10-07"
        assert request.tags["dagster/retry_strategy"] == "FROM_FAILURE"
        assert request.tags[_constants.ALIAS_TAG] == _helpers.ALIAS

    def test_two_same_named_attachments_are_two_deliveries(self) -> None:
        """Constant attachment names never collapse deliveries."""
        result, _ = _tick(
            [
                _helpers.message(
                    _helpers.attachment("Pick Slip_1.xlsx", identifier="a1"),
                    _helpers.attachment("Pick Slip_1.xlsx", identifier="a2"),
                )
            ]
        )
        assert len({r.run_key for r in result.run_requests or []}) == 2

    def test_the_bound_message_is_requested_again_under_the_same_key(
        self,
    ) -> None:
        """The look-back re-lists the newest message, and its unchanged
        run key makes that a no-op."""
        message = _helpers.message()
        first, _ = _tick([message])
        second, reader = _tick([message], cursor=first.cursor)
        assert reader.list_deliveries.call_args.args[0] == (
            message.received_at - _constants.SENSOR_LOOKBACK
        )
        assert [r.run_key for r in second.run_requests or []] == [
            r.run_key for r in first.run_requests or []
        ]

    def test_unroutable_attachments_go_to_quarantine(self) -> None:
        """No partition: the quarantine job is not per feed."""
        result, _ = _tick(
            [_helpers.message(_helpers.attachment("Renamed.xlsx"))]
        )
        (request,) = result.run_requests or []
        assert request.job_name == "vendor_email_quarantine"
        assert request.run_key is not None
        assert request.run_key.startswith("vm:quarantine:")
        assert request.partition_key is None
        assert "pattern" in request.tags[_constants.REASON_TAG]

    def test_a_sender_routed_delivery_runs_its_feed_with_no_alias(
        self,
    ) -> None:
        """A BCC'd report lists no recipient; its run says so rather
        than naming an alias that did not route it."""
        stock = _helpers.feed(
            feed_id="acme_stock",
            aliases=(),
            senders=("no-reply@acme.example",),
            attachment_globs=("stock_*.csv",),
            file_format="csv",
        )
        reader = mock.MagicMock(spec=_graph.MailReader)
        reader.list_deliveries.return_value = _graph.Page(
            (
                _helpers.message(
                    _helpers.attachment("Stock_1.csv"),
                    sender="no-reply@acme.example",
                    recipients=(),
                ),
            ),
            False,
        )
        result = sensors.evaluate_tick(
            dagster.build_sensor_context(),
            reader,
            (_FEED, stock),
            _TARGETS._replace(
                feed_jobs={
                    **_TARGETS.feed_jobs,
                    "acme_stock": "vendor_email_acme_stock",
                }
            ),
        )
        (request,) = result.run_requests or []
        assert request.job_name == "vendor_email_acme_stock"
        assert request.tags[_constants.ALIAS_TAG] == ""
        assert request.tags[_constants.SENDER_TAG] == "no-reply@acme.example"

    def test_run_retries_never_repeat_a_step_failure(self) -> None:
        """The run-retry daemon uses only this tag. Without it, a refused
        delivery is fetched twice more."""
        result, _ = _tick(
            [
                _helpers.message(
                    _helpers.attachment("Pick Slip_1.xlsx", identifier="a1"),
                    _helpers.attachment("Renamed.xlsx", identifier="a2"),
                )
            ]
        )
        requests = result.run_requests or []
        assert sorted(str(request.job_name) for request in requests) == [
            "vendor_email_acme_pickslip",
            "vendor_email_quarantine",
        ]
        for request in requests:
            assert (
                request.tags["dagster/retry_on_asset_or_op_failure"] == "false"
            )
            assert request.tags["dagster/max_retries"] == "2"

    def test_marketing_mail_requests_nothing(self) -> None:
        """No alias, no work."""
        result, _ = _tick(
            [_helpers.message(recipients=("smarketing@sharkninja.com",))]
        )
        assert not result.run_requests


class TestCursor:
    """Tests where the next tick starts."""

    def test_a_first_tick_starts_at_the_fixed_start_date(self) -> None:
        """Never a rolling window."""
        _, reader = _tick([])
        assert reader.list_deliveries.call_args.args[0] == (
            _constants.SENSOR_START_DATE
        )

    def test_an_unreadable_cursor_starts_again_safely(self) -> None:
        """Run keys make re-listing harmless."""
        _, reader = _tick([], cursor="not json")
        assert reader.list_deliveries.call_args.args[0] == (
            _constants.SENSOR_START_DATE
        )

    def test_a_naive_cursor_timestamp_is_read_as_utc(self) -> None:
        """A hand-set cursor without an offset is UTC. The old `last_seen`
        key of a cursor is ignored."""
        moment = _constants.SENSOR_START_DATE + datetime.timedelta(days=2)
        naive = moment.replace(tzinfo=None).isoformat()
        stored = {"since": naive, "last_seen": {"acme_pickslip": naive}}
        cursor = sensors.read_cursor(json.dumps({**stored, "resume": naive}))
        assert (cursor.since, cursor.resume) == (moment, moment)
        result, reader = _tick([], cursor=json.dumps(stored))
        assert reader.list_deliveries.call_args.args[0] == (
            moment - _constants.SENSOR_LOOKBACK
        )
        assert result.cursor is not None

    def test_a_capped_listing_resumes_from_its_newest_message(self) -> None:
        """A busy mailbox is read across several ticks, the next one
        continuing where this one stopped rather than looking back."""
        later = _helpers.RECEIVED_AT + datetime.timedelta(minutes=5)
        result, _ = _tick(
            [
                _helpers.message(),
                _helpers.message(identifier="msg-2", received_at=later),
            ],
            truncated=True,
        )
        stored = json.loads(result.cursor or "")
        assert stored["since"] == later.isoformat()
        assert stored["resume"] == later.isoformat()
        _, reader = _tick([], cursor=result.cursor)
        assert reader.list_deliveries.call_args.args[0] == later

    def test_each_tick_looks_back_from_the_newest_change_read(self) -> None:
        """Graph can list a change late. The look-back reads it on a later
        tick."""
        cursor = sensors.write_cursor(sensors.Cursor(_helpers.RECEIVED_AT))
        _, reader = _tick([], cursor=cursor)
        assert reader.list_deliveries.call_args.args[0] == (
            _helpers.RECEIVED_AT - _constants.SENSOR_LOOKBACK
        )

    def test_the_look_back_never_precedes_the_start_date(self) -> None:
        """No partition exists before the start date."""
        cursor = sensors.write_cursor(
            sensors.Cursor(_constants.SENSOR_START_DATE)
        )
        _, reader = _tick([], cursor=cursor)
        assert reader.list_deliveries.call_args.args[0] == (
            _constants.SENSOR_START_DATE
        )

    def test_a_complete_listing_looks_back_again_next_tick(self) -> None:
        """Once a capped pass has caught up, the window is re-read."""
        truncated = sensors.write_cursor(
            sensors.Cursor(_helpers.RECEIVED_AT, resume=_helpers.RECEIVED_AT)
        )
        result, _ = _tick([_helpers.message()], cursor=truncated)
        assert json.loads(result.cursor or "")["resume"] is None
        _, reader = _tick([], cursor=result.cursor)
        assert reader.list_deliveries.call_args.args[0] == (
            _helpers.RECEIVED_AT - _constants.SENSOR_LOOKBACK
        )

    def test_mail_moved_in_late_is_read_on_its_received_date(self) -> None:
        """A move changes the mail, so the listing reads mail moved in late.
        Its partition is its received date."""
        moved = _helpers.message(
            received_at=_helpers.RECEIVED_AT - datetime.timedelta(days=3)
        )._replace(modified_at=_helpers.RECEIVED_AT)
        result, _ = _tick([moved], truncated=True)
        (request,) = result.run_requests or []
        assert request.partition_key == "2026-10-04"
        stored = json.loads(result.cursor or "")
        assert (
            stored["since"]
            == stored["resume"]
            == (_helpers.RECEIVED_AT.isoformat())
        )

    def test_a_capped_listing_resumes_at_its_newest_change(self) -> None:
        """The next tick reads on from the newest change, with no gap."""
        start = _helpers.RECEIVED_AT
        later = start + datetime.timedelta(seconds=5)
        cursor = sensors.write_cursor(sensors.Cursor(start, resume=start))
        context = dagster.build_sensor_context(cursor=cursor)
        reader = mock.MagicMock(spec=_graph.MailReader)
        message = _helpers.message(received_at=start)
        reader.list_deliveries.return_value = _graph.Page(
            (message._replace(modified_at=later),), True
        )
        result = sensors.evaluate_tick(context, reader, (_FEED,), _TARGETS)
        assert json.loads(result.cursor or "")["resume"] == later.isoformat()

    def test_an_unsettled_second_is_where_the_next_tick_starts(self) -> None:
        """Its reads never agreed, so it is listed again, even before the
        newest change of a capped listing."""
        start = _helpers.RECEIVED_AT
        unsettled = start + datetime.timedelta(seconds=2)
        context = dagster.build_sensor_context(
            cursor=sensors.write_cursor(sensors.Cursor(start, resume=start))
        )
        reader = mock.MagicMock(spec=_graph.MailReader)
        message = _helpers.message(received_at=start)._replace(
            modified_at=start + datetime.timedelta(seconds=5)
        )
        for truncated in (True, False):
            reader.list_deliveries.return_value = _graph.Page(
                (message,), truncated, unsettled
            )
            result = sensors.evaluate_tick(context, reader, (_FEED,), _TARGETS)
            assert json.loads(result.cursor or "")["resume"] == (
                unsettled.isoformat()
            )

    def test_re_listing_loaded_mail_requests_nothing_new(self) -> None:
        """Mail listed again keeps its run key, which Dagster drops. The
        cursor never moves back."""
        older = _helpers.message(
            received_at=_helpers.RECEIVED_AT - datetime.timedelta(days=1)
        )
        newest = _helpers.message(identifier="msg-2")
        first, _ = _tick([older, newest])
        second, _ = _tick([older, newest], cursor=first.cursor)
        assert sorted(r.run_key or "" for r in second.run_requests or []) == (
            sorted(r.run_key or "" for r in first.run_requests or [])
        )
        assert json.loads(second.cursor or "")["since"] == (
            _helpers.RECEIVED_AT.isoformat()
        )


class TestReadOnly:
    """Tests that a tick only ever lists the mailbox."""

    def test_the_only_call_is_the_listing(self) -> None:
        """Branch deployments run this sensor against the same mailbox."""
        _, reader = _tick([_helpers.message()])
        assert [call[0] for call in reader.method_calls] == ["list_deliveries"]


@pytest.mark.parametrize(
    ("environment", "status"),
    [
        (env_id.Environment.PROD, dagster.DefaultSensorStatus.RUNNING),
        (env_id.Environment.STG, dagster.DefaultSensorStatus.STOPPED),
        (env_id.Environment.DEV, dagster.DefaultSensorStatus.STOPPED),
    ],
)
def test_only_prod_reads_the_shared_mailbox(
    environment: env_id.Environment, status: dagster.DefaultSensorStatus
) -> None:
    """A branch deployment is STG, and must not fetch PROD's mail."""
    assert sensors.default_status(environment) == status


class TestResolvedRequests:
    """Tests the feed runs the mailbox sensor requests for files the
    content check resolved."""

    @staticmethod
    def _record(run_id: str, feed_id: str) -> mock.MagicMock:
        """A content check's materialization naming `feed_id`, or none."""
        record = mock.MagicMock(run_id=run_id)
        record.asset_materialization.metadata = {
            _constants.RESOLVED_FEED_KEY: dagster.MetadataValue.text(feed_id)
        }
        return record

    @staticmethod
    def _instance(records: list[mock.MagicMock]) -> mock.MagicMock:
        """An instance holding these records, each run tagged with one
        quarantined delivery."""
        instance = mock.MagicMock()
        instance.fetch_materializations.return_value = mock.MagicMock(
            records=records, cursor="9"
        )
        quarantined = _helpers.delivery(feed_id=_constants.QUARANTINE_FEED_ID)
        instance.get_run_by_id.return_value = mock.MagicMock(
            tags=quarantined.to_tags()
        )
        return instance

    def test_a_resolved_file_gets_its_feeds_run(self) -> None:
        """Keyed like a matched delivery's run, for its received date."""
        instance = self._instance([self._record("q-1", "acme_pickslip")])
        requests, checked = sensors.resolved_requests(instance, "7", _TARGETS)
        assert len(requests) == 1
        request = requests[0]
        delivery = _helpers.delivery()
        assert request.job_name == _TARGETS.feed_jobs["acme_pickslip"]
        assert request.run_key == _storage.run_key(
            "acme_pickslip", delivery.key
        )
        assert request.partition_key == delivery.received_date
        assert request.tags[_constants.RESOLVED_BY_TAG] == "q-1"
        assert request.tags["dagster/max_retries"]
        assert checked == "9"
        kwargs = instance.fetch_materializations.call_args.kwargs
        assert (kwargs["cursor"], kwargs["ascending"]) == ("7", True)

    def test_an_unresolved_check_reads_no_run(self) -> None:
        """The sensor never looks up the run of a check that names no feed."""
        instance = self._instance(
            [self._record("q-1", ""), self._record("q-2", "gone_feed")]
        )
        requests, checked = sensors.resolved_requests(instance, None, _TARGETS)
        assert (requests, checked) == ([], "9")
        assert not instance.get_run_by_id.called

    def test_no_new_check_keeps_the_cursor(self) -> None:
        """An empty page must not move the cursor back to the start."""
        assert sensors.resolved_requests(
            self._instance([]), "7", _TARGETS
        ) == (
            [],
            "7",
        )

    def test_the_mailbox_tick_requests_it_and_keeps_the_cursor(self) -> None:
        """One sensor requests both kinds of run. A run key it spent on a
        resolved load does not run again when the mail is listed again."""
        reader = mock.create_autospec(_graph.MailReader, instance=True)
        reader.list_deliveries.return_value = _graph.Page((), False, None)
        instance = self._instance([self._record("q-1", "acme_pickslip")])
        result = sensors.evaluate_tick(
            dagster.build_sensor_context(),
            reader,
            (_FEED,),
            _TARGETS,
            instance,
        )
        (request,) = result.run_requests or []
        assert request.tags[_constants.RESOLVED_BY_TAG] == "q-1"
        assert sensors.read_cursor(result.cursor).checked == "9"

    def test_a_listed_twin_keeps_the_quarantine_link(self) -> None:
        """The mail and its content check in one tick give one run, tagged
        with the quarantine run."""
        reader = mock.create_autospec(_graph.MailReader, instance=True)
        reader.list_deliveries.return_value = _graph.Page(
            (_helpers.message(),), False, None
        )
        instance = self._instance([self._record("q-1", "acme_pickslip")])
        result = sensors.evaluate_tick(
            dagster.build_sensor_context(),
            reader,
            (_FEED,),
            _TARGETS,
            instance,
        )
        (request,) = result.run_requests or []
        assert request.tags[_constants.RESOLVED_BY_TAG] == "q-1"

    def test_the_checked_cursor_round_trips(self) -> None:
        """A stored cursor keeps its place in the content checks."""
        cursor = sensors.Cursor(_helpers.RECEIVED_AT, checked="42")
        assert sensors.read_cursor(sensors.write_cursor(cursor)) == cursor
