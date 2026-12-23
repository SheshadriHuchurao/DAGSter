"""Tests landing a quarantined attachment and recording why."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

from collections.abc import Callable, Mapping
from typing import Any, Final, cast
from unittest import mock

import pytest

import dagster
from sharkninja.vendor_email import (
    _constants,
    _graph,
    _manifest,
    _matching,
    _storage,
    sensors,
)
from sharkninja.vendor_email.assets import _checks, quarantine
from sharkninja.vendor_email.records import nfi_inventory
from tests.unit.vendor_email import _helpers


def _body() -> Callable[..., Any]:
    """The quarantine asset's function, unwrapped so mocks stand in for
    resources."""
    return cast(
        Callable[..., Any],
        cast(
            Any, quarantine.vendor_email_quarantine_raw_in_s3.op.compute_fn
        ).decorated_fn,
    )


def _serving_reader(content: bytes) -> _graph.MailReader:
    """A real reader whose HTTP session serves `content` for any GET, so
    the download's own name and size rules run."""
    reader = _graph.MailReader(
        mailbox="smarketing@sharkninja.com",
        tenant_id="t",
        client_id="c",
        client_secret="s",
    )
    reader._session = session = mock.MagicMock()
    served = mock.MagicMock(status_code=200)
    served.__enter__.return_value = served
    served.iter_content.return_value = [content]
    session.get.return_value = served
    return reader


def test_lands_the_bytes_and_records_the_reason() -> None:
    """The bytes are kept so the file can be replayed once fixed."""
    delivery = _helpers.delivery(feed_id=_constants.QUARANTINE_FEED_ID)
    context = mock.MagicMock()
    context.run.tags = {
        **delivery.to_tags(),
        _constants.REASON_TAG: "matches 2 feeds",
        _constants.CANDIDATES_TAG: "a,b",
    }
    with (
        mock.patch.object(
            quarantine._factory, "land", return_value=delivery
        ) as land,
        mock.patch.object(quarantine._manifest._snowflake, "Client"),
        mock.patch.object(quarantine._manifest, "ensure"),
        mock.patch.object(quarantine._manifest, "record") as record,
    ):
        result = _body()(
            context, mock.MagicMock(), mock.MagicMock(), mock.MagicMock()
        )
    assert land.call_args.args[2] == _storage.QUARANTINE_DATA_SET
    entry = record.call_args.args[1]
    assert (entry.status, entry.reason, entry.candidates) == (
        _manifest.Status.QUARANTINED,
        "matches 2 feeds",
        ("a", "b"),
    )
    assert result.metadata["reason"] == "matches 2 feeds"


def test_an_attachment_graph_cannot_serve_is_still_recorded() -> None:
    """A quarantined delivery whose bytes cannot be fetched keeps its
    manifest row, with both reasons, so it is not lost from view."""
    delivery = _helpers.delivery(feed_id=_constants.QUARANTINE_FEED_ID)
    context = mock.MagicMock()
    context.run.tags = {
        **delivery.to_tags(),
        _constants.REASON_TAG: "matches 2 feeds",
    }
    with (
        mock.patch.object(
            quarantine._factory,
            "land",
            side_effect=dagster.Failure("HTTP 405", allow_retries=False),
        ),
        mock.patch.object(quarantine._manifest._snowflake, "Client"),
        mock.patch.object(quarantine._manifest, "ensure"),
        mock.patch.object(quarantine._manifest, "record") as record,
        pytest.raises(dagster.Failure, match="405"),
    ):
        _body()(context, mock.MagicMock(), mock.MagicMock(), mock.MagicMock())
    entry = record.call_args.args[1]
    assert entry.status == _manifest.Status.QUARANTINED
    assert "matches 2 feeds" in entry.reason and "405" in entry.reason


@pytest.mark.parametrize("last", [False, True])
def test_a_transient_fault_is_recorded_only_on_the_last_retry(
    last: bool,
) -> None:
    """A retry can still fetch it. Once none is left, it keeps a row."""
    delivery = _helpers.delivery(feed_id=_constants.QUARANTINE_FEED_ID)
    context = mock.MagicMock()
    context.run.tags = delivery.to_tags()
    context.retry_number = (
        _constants.FETCH_RETRY_POLICY.max_retries if last else 0
    )
    with (
        mock.patch.object(
            quarantine._factory, "land", side_effect=OSError("reset")
        ),
        mock.patch.object(quarantine._manifest, "record_alone") as record,
        pytest.raises(OSError, match="reset"),
    ):
        _body()(context, mock.MagicMock(), mock.MagicMock(), mock.MagicMock())
    assert record.called is last


def test_nothing_quarantined_fails_while_anything_is_held() -> None:
    """Red until every quarantined delivery is loaded or ages out."""
    assert _checks.quarantine_result(0).passed
    held = _checks.quarantine_result(2)
    assert not held.passed
    assert held.metadata["quarantined"].value == 2


def test_nothing_quarantined_counts_the_manifest_over_the_lookback() -> None:
    """The check ensures the manifest, then counts over the lookback."""
    check = cast(
        Callable[..., Any],
        cast(
            Any, _checks.nothing_quarantined.node_def
        ).compute_fn.decorated_fn,
    )
    with (
        mock.patch.object(_checks._manifest, "ensure") as ensure,
        mock.patch.object(
            _checks._manifest, "quarantined_count", return_value=3
        ) as count,
    ):
        result = check(mock.MagicMock(), mock.MagicMock(), mock.MagicMock())
    assert ensure.called
    assert count.call_args.args[1] == _constants.QUARANTINE_LOOKBACK_DAYS
    assert (result.passed, result.metadata["quarantined"].value) == (False, 3)


def test_an_unnamed_attachment_is_quarantined_under_a_stand_in_name() -> None:
    """An attachment with no name gets a stand-in name, so it lands
    and is recorded QUARANTINED."""
    message = _helpers.message(_helpers.attachment(name=""))
    (attachment,) = message.attachments
    decision = _matching.decide(message, attachment, (_helpers.feed(),))
    assert decision.action == "quarantine"
    request = sensors.run_request(
        message,
        attachment,
        decision,
        sensors.Targets({}, "vendor_email_quarantine"),
    )
    name = request.tags[_constants.ATTACHMENT_NAME_TAG]
    assert name == _storage.usable_name("att-1", "")
    assert name and name == _storage.usable_name("att-1", "  ")
    context = mock.MagicMock()
    context.run.tags = request.tags
    s3_resource = mock.MagicMock()
    with (
        mock.patch.object(quarantine._manifest._snowflake, "Client"),
        mock.patch.object(quarantine._manifest, "ensure"),
        mock.patch.object(quarantine._manifest, "record") as record,
    ):
        _body()(
            context,
            _serving_reader(b"%PDF-1.7"),
            s3_resource,
            mock.MagicMock(),
        )
    entry = record.call_args.args[1]
    assert entry.status == _manifest.Status.QUARANTINED
    assert entry.delivery.file_name == name
    raw_key = str(
        _storage.raw_object(_storage.QUARANTINE_DATA_SET, entry.delivery).path
    )
    assert name in raw_key
    uploads = s3_resource.get_client.return_value.upload_file.call_args_list
    assert raw_key in [call.args[2] for call in uploads]


def _checked(
    tags: dict[str, str], resolution: Any, s3_fault: Exception | None = None
) -> tuple[dagster.MaterializeResult, Any]:
    """Runs the content-check asset with S3 and the check mocked."""
    delivery = _helpers.delivery(feed_id=_constants.QUARANTINE_FEED_ID)
    context = mock.MagicMock()
    context.run.tags = {**delivery.to_tags(), **tags}
    body = cast(
        Callable[..., Any],
        cast(
            Any, quarantine.vendor_email_quarantine_content_check.op.compute_fn
        ).decorated_fn,
    )
    with (
        mock.patch.object(
            quarantine._storage, "download", side_effect=s3_fault
        ),
        mock.patch.object(
            quarantine._resolving, "resolve", side_effect=[resolution]
        ) as resolve,
    ):
        result = body(context, mock.MagicMock(), mock.MagicMock())
    return result, resolve


_RESOLVABLE: Final[dict[str, str]] = {
    _constants.REASON_TAG: "nfi_607_pickslip: name does not match",
    _constants.CANDIDATES_TAG: "nfi_607_pickslip",
    _constants.RESOLVABLE_TAG: "true",
}


def test_a_resolved_file_names_its_feed_for_the_sensor() -> None:
    """The mailbox sensor reads the feed from the check's metadata. The
    check gives the candidates and the whole catalog to the resolver."""
    feed = nfi_inventory.PICKSLIP_607
    result, resolve = _checked(
        _RESOLVABLE, quarantine._resolving.Resolution(feed, "its columns fit")
    )
    assert [f.feed_id for f in resolve.call_args.args[2]] == [
        "nfi_607_pickslip"
    ]
    assert len(resolve.call_args.args[3]) == len(quarantine.catalog.FEEDS)
    assert (
        _metadata(result)[_constants.RESOLVED_FEED_KEY] == "nfi_607_pickslip"
    )


def test_an_unresolved_file_names_no_feed() -> None:
    """A file the content fits nowhere stays held for a person."""
    result, _ = _checked(
        _RESOLVABLE,
        quarantine._resolving.Resolution(None, "its columns fit no feed"),
    )
    assert _metadata(result)[_constants.RESOLVED_FEED_KEY] == ""
    assert _metadata(result)["reason"] == "its columns fit no feed"


def test_old_tags_do_not_get_past_a_sender_rule() -> None:
    """Tags from before a `sender_globs` rule keep old candidates. The
    check drops one whose rule refuses the sender."""
    _, resolve = _checked(
        {
            _constants.CANDIDATES_TAG: "tholen_pickslip",
            _constants.RESOLVABLE_TAG: "true",
            _constants.ATTACHMENT_NAME_TAG: "Pick Slip Report 1.csv",
            _constants.SENDER_TAG: "warehouse.prdp@dsv.com",
        },
        quarantine._resolving.Resolution(None, "its columns fit no feed"),
    )
    assert not resolve.call_args.args[2]


def test_only_a_resolvable_quarantine_is_checked() -> None:
    """The check reads no forward, spoof or mail to an unknown alias."""
    result, resolve = _checked(
        {_constants.REASON_TAG: "sender x is not expected"}, None
    )
    assert not resolve.called
    assert _metadata(result)[_constants.RESOLVED_FEED_KEY] == ""


def test_an_s3_fault_fails_the_check_so_it_retries() -> None:
    """The check raises a transient fault for the step's retries. It
    does not hold or load the file."""
    with pytest.raises(OSError, match="s3 down"):
        _checked(_RESOLVABLE, None, OSError("s3 down"))


def test_the_check_holds_no_graph_slot() -> None:
    """Fitting and Snowflake reads must not block mailbox fetches."""
    assert quarantine.vendor_email_quarantine_content_check.op.pool is None


def _metadata(result: dagster.MaterializeResult) -> Mapping[str, Any]:
    """A result's metadata, which the content check always sets."""
    assert result.metadata is not None
    return result.metadata
