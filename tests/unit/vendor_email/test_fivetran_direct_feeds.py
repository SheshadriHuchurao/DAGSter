"""Tests the three reports that went only to Fivetran until now."""

import io
import pathlib
import zipfile
from typing import Final

import pytest

from sharkninja.vendor_email import _feeds, _parsing
from sharkninja.vendor_email.records import gxo, nfi_inventory, universal
from tests.unit.vendor_email import _helpers, _parsing_helpers

# The attachment name each report reached Fivetran or the mailbox under.
_NAMES: Final = (
    (gxo.B2B, "GXO_CCC_Pickslip Status.csv"),
    (
        nfi_inventory.PICKSLIP_607,
        "Report view of WM-SHK-OUT110 Pickslip Report(607-2 hour).csv",
    ),
    (universal.PICKSLIP, "UW_SN_PickSlipReport_20261014020159.zip"),
)
_BARE_MAILBOX: Final = "smarketing@sharkninja.com"
_SAMPLE: Final = {
    "VARCHAR": "x",
    "NUMBER(38,0)": "1",
    "FLOAT": "1.5",
    "DATE": "2026-10-14",
    "TIMESTAMP_NTZ": "2026-10-14 08:00:00",
}


@pytest.mark.parametrize(
    ("feed", "name"), _NAMES, ids=[feed.feed_id for feed, _ in _NAMES]
)
def test_the_alias_and_sender_route_the_report_to_its_feed(
    feed: _feeds.Feed, name: str
) -> None:
    """The vendor's mailer loads it, on the alias or, with none, on the bare
    mailbox. Another sender is not loaded."""
    sender = feed.senders[0]
    recipients = feed.aliases or (_BARE_MAILBOX,)
    decision = _helpers.decide(sender, recipients, name)
    assert decision.action == "load"
    assert decision.feed is not None
    assert decision.feed.feed_id == feed.feed_id
    stranger = _helpers.decide("someone@example.com", recipients, name)
    assert stranger.action != "load"


def test_universals_d2c_alias_still_routes_its_d2c_report() -> None:
    """The pick slip feed routes by sender only when no alias is known."""
    (sender,) = universal.PICKSLIP.senders
    decision = _helpers.decide(
        sender, universal.D2C.aliases, "UW_SN_PickSlipReport_1.zip"
    )
    assert decision.feed != universal.PICKSLIP


def test_gxos_d2c_alias_still_routes_its_d2c_report() -> None:
    """GXO's one sender sends both reports. The D2C alias keeps its own."""
    (sender,) = gxo.B2B.senders
    decision = _helpers.decide(
        sender, gxo.D2C.aliases, "GXO_CCC_DTC_Pickslip_Status.xlsx"
    )
    assert (decision.action, decision.feed) == ("load", gxo.D2C)


@pytest.mark.parametrize(
    ("feed", "name"), _NAMES, ids=[feed.feed_id for feed, _ in _NAMES]
)
def test_a_row_under_the_assumed_headers_loads(
    tmp_path: pathlib.Path, feed: _feeds.Feed, name: str
) -> None:
    """Every declared column reads its cell, with nothing unreadable."""
    columns = feed.columns
    text = (
        feed.delimiter.join(column.header for column in columns)
        + "\n"
        + feed.delimiter.join(_SAMPLE[column.sql_type] for column in columns)
        + "\n"
    ).encode()
    if feed.file_format == "zip":
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("UW_SN_PickSlipReport_20261014020159.csv", text)
        text = buffer.getvalue()
    path = _parsing_helpers.write(tmp_path, "attachment", text)
    (parsed,) = _parsing.parse_delivery(
        path, name, feed, tmp_path / "w", _parsing_helpers.LOGGER
    )
    assert len(parsed.frame) == 1
    assert not any(parsed.unreadable.values())
    assert list(parsed.frame.columns[:-1]) == [c.name for c in columns]
