"""Tests Motivational's small-parcel invoice feed against its live
workbooks of 2026-09-08 to 2026-10-03."""

import pathlib
from typing import Final
from unittest import mock

import openpyxl

from sharkninja.vendor_email import _parsing
from sharkninja.vendor_email.records import motivational_parcel

_FEED: Final = motivational_parcel.FEED
_LIVE_HEADERS: Final = (
    "Carrier",
    "Location",
    "Order ID",
    "Client Name",
    "Tracking Number",
    "Transaction Date",
    "Service",
    "Description",
    "Customer Name",
    "Customer Address",
    "Customer Address 2",
    "Customer City",
    "Customer State",
    "Customer ZIP",
    "Customer Country",
    "Zone",
    "Billed Weight (lbs)",
    "Base Price",
    "FSC",
    "Resi",
    "DAS",
    "EDAS",
    "Duties",
    "Taxes",
    "Other",
    "Total Price",
    "ReferenceNum",
    "PoNum",
    "Height",
    "Width",
    "Length",
    "Actual Weight (lbs)",
    "Service2",
)
LIVE_HEADERS: Final = ((_FEED, _LIVE_HEADERS),)


def test_the_parcels_sheet_is_read_below_its_blank_row(
    tmp_path: pathlib.Path,
) -> None:
    """The `Summary` sheet comes first. `Consol PLD` opens with a blank
    row and a blank first column. Duties and taxes carry cents."""
    workbook = openpyxl.Workbook()
    summary = workbook.active
    assert summary is not None
    summary.title = "Summary"
    summary.append(["Motivational DPP"])
    parcels = workbook.create_sheet("Consol PLD")
    parcels.append([None])
    parcels.append([None, *_LIVE_HEADERS])
    parcels.append(
        [None, "ONTRAC", "MTN", "FO-6744358"]
        + [None] * 19
        + [1.25, 0.5, None, 8.02]
    )
    path = tmp_path / "invoice.xlsx"
    workbook.save(path)
    parsed = _parsing.parse_file(path, path.name, _FEED, mock.MagicMock())
    row = parsed.frame.iloc[0]
    assert tuple(
        row[["order_id", "total_price", "duties", "taxes", "_row_number"]]
    ) == ("FO-6744358", "8.02", "1.25", "0.5", 1)
    assert (parsed.sheet, parsed.undeclared) == ("Consol PLD", ())
