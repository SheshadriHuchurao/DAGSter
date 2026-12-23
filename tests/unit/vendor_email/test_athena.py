"""Tests Athena's sender-routed stock feed against its live header."""

import pathlib
from typing import Final
from unittest import mock

from sharkninja.vendor_email import _parsing
from sharkninja.vendor_email.records import athena
from tests.unit.vendor_email import _helpers

_LIVE_HEADERS: Final = (
    "Actual_Stock",
    "WarehouseName",
    "skuCode",
    "skuDescription",
    "stockLevel",
    "InFlight_Qty",
    "lastErpSync",
    "lastIntershopSync",
    "lastAlert",
)
LIVE_HEADERS: Final = ((athena.FEED, _LIVE_HEADERS),)


def test_a_live_delivery_routes_to_the_feed() -> None:
    """Athena's sender and file name load with no alias."""
    decision = _helpers.decide(
        "no_reply@sharkninja.com", (), "Real Available Stock B2C.csv"
    )
    assert (decision.action, decision.feed) == ("load", athena.FEED)


def test_a_live_header_parses_with_no_absent_column(
    tmp_path: pathlib.Path,
) -> None:
    """Every declared column reads from the live header."""
    path = tmp_path / "Real Available Stock B2C.csv"
    path.write_text(",".join(_LIVE_HEADERS) + "\n", encoding="utf-8")
    parsed = _parsing.parse_file(
        path, path.name, athena.FEED, mock.MagicMock()
    )
    assert parsed.absent == ()
