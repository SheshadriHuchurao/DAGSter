"""Tests XPO's feed against its live reports of 2026-09-27 and
2026-10-07. The later report has no `[Trailer ID]`."""

import pathlib
from typing import Final
from unittest import mock

import pandas as pd

from sharkninja.vendor_email import _parsing
from sharkninja.vendor_email.records import xpo
from tests.unit.vendor_email import _helpers

_HEADERS_2026_09_27: Final = (
    "[Shipment Number]",
    "[Carrier]",
    "[Carrier Reference Number]",
    "[Customer Name]",
    "[Booking Reference]",
    "[Shipment Create Date]",
    "[Current Booking/Collection Date]",
    "[Original Booking/Collection Date]",
    "[Appointment Request Date]",
    "[Delivery Date]",
    "[Delivery Appointment]",
    "[Driver Arrival]",
    "[Departure Date]",
    "[Routing Status]",
    "[Status]",
    "[Ship to City]",
    "[Ship to Country]",
    "[Trailer ID]",
    "[Item]",
    "[Item Description]",
    "[Customer PO]",
    "[Original Total Units]",
    "[Ship to Address1]",
    "[Original Total Cartons]",
    "[Total Units]",
    "[Total Cartons]",
    "[Qty Short]",
    "[Original Total Value]",
    "[Total Value]",
    "[Booking Window Start Date]",
    "[Booking Window End Date]",
)

_HEADERS_2026_10_07: Final = (
    "[Shipment Number]",
    "[Carrier]",
    "[Carrier Reference Number]",
    "[Customer Name]",
    "[Booking Reference]",
    "[Shipment Create Date]",
    "[Current Booking/Collection Date]",
    "[Original Booking/Collection Date]",
    "[Appointment Request Date]",
    "[Delivery Date]",
    "[Delivery Appointment]",
    "[Driver Arrival]",
    "[Departure Date]",
    "[Routing Status]",
    "[Status]",
    "[Ship to City]",
    "[Ship to Country]",
    "[Item]",
    "[Item Description]",
    "[Customer PO]",
    "[Original Total Units]",
    "[Ship to Address1]",
    "[Original Total Value]",
    "[Original Total Cartons]",
    "[Total Units]",
    "[Total Cartons]",
    "[Qty Short]",
    "[Total Value]",
    "[Booking Window Start Date]",
    "[Booking Window End Date]",
)
LIVE_HEADERS: Final = (
    (xpo.FEED, _HEADERS_2026_09_27),
    (xpo.FEED, _HEADERS_2026_10_07),
)


def test_iso_timestamps_keep_their_milliseconds(
    tmp_path: pathlib.Path,
) -> None:
    """XPO writes `2026-07-30T15:15:45.407`. Fivetran kept the fraction.
    Every such cell is readable."""
    path = tmp_path / "Pick Slip 2026-10-07 1530.csv"
    row = {header: "" for header in _HEADERS_2026_10_07}
    row["[Shipment Create Date]"] = "2026-07-30T15:15:45.407"
    row["[Departure Date]"] = "2026-09-11T04:12:00"
    pd.DataFrame([row]).to_csv(path, index=False)
    parsed = _parsing.parse_file(path, path.name, xpo.FEED, mock.MagicMock())
    assert parsed.frame.loc[0, "_shipment_create_date_"] == (
        "2026-07-30 15:15:45.407000"
    )
    assert parsed.frame.loc[0, "_departure_date_"] == (
        "2026-09-11 04:12:00.000000"
    )
    assert (parsed.unreadable, parsed.absent) == ({}, ("_trailer_id_",))


def test_a_live_delivery_routes_to_the_feed() -> None:
    """XPO's mailer, alias and report name load into the XPO feed."""
    decision = _helpers.decide(
        "powerbi_trs-eu@xpo.com",
        ("smarketing+xpopick@sharkninja.com",),
        "Pick Slip 2026-10-07 1530.csv",
    )
    assert (decision.action, decision.feed) == ("load", xpo.FEED)


def test_the_split_header_keeps_its_fivetran_name() -> None:
    """dbt reads `_ship_to_address_1_`, the name Fivetran gave the header."""
    renamed = {
        c.name: c.header for c in xpo.FEED.columns if c.header != c.name
    }
    assert renamed == {"_ship_to_address_1_": "_ship_to_address1_"}
