"""Tests Delmar's container report feed against its live workbooks of
2026-09-03 to 2026-10-07, and every census file name."""

import datetime
import pathlib
from typing import Final
from unittest import mock

import openpyxl

from sharkninja.vendor_email import _parsing
from sharkninja.vendor_email.records import delmar

_LIVE_HEADERS: Final = (
    "Status ",
    "Container#",
    "Delmar Reference ",
    "Bl",
    "Sku",
    "Pedimento#",
    "Proforma Sent",
    "ETA Update",
    "Unloading",
    "Load Port",
    "Terminal",
    "Credit //Release",
    "Naviera",
    "CB Inspection Date",
    "Uva Receipt",
    "Last Free Storage Day",
    "Fecha de pago",
    "Fiscal traffic light",
    "Appointment Date",
    "Customs clearance",
    "ETA  WH",
    "Storages Overdue ",
    "Empty container return",
    "Last free demurrage day",
)
LIVE_HEADERS: Final = ((delmar.FEED, _LIVE_HEADERS),)


def test_dates_are_utc_instants_and_blank_columns_are_ignored(
    tmp_path: pathlib.Path,
) -> None:
    """Excel dates load as UTC. Trailing blank-header columns are
    decoration, not undeclared columns."""
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    assert sheet is not None
    sheet.title = "DATA_FORMULADA"
    sheet.append([*_LIVE_HEADERS, None, None])
    row: list[object] = ["16 Delivered", "TCLU1795189", *[None] * 6]
    row += [datetime.datetime(2025, 4, 7), *[None] * 17]
    sheet.append(row)
    path = tmp_path / "Delmar Container Report.xlsx"
    workbook.save(path)
    parsed = _parsing.parse_file(
        path, path.name, delmar.FEED, mock.MagicMock()
    )
    assert (
        parsed.frame.loc[0, "unloading"] == "2025-04-07T00:00:00.000000+00:00"
    )
    assert parsed.undeclared == ()
    assert parsed.unreadable == {}
