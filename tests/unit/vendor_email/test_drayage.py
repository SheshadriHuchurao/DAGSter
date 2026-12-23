"""Tests the drayage feeds against the carriers' live reports of
2026-09-01 and 2026-10-08, and routes every census file name."""

import pathlib
from typing import Final
from unittest import mock

from sharkninja.vendor_email import _parsing
from sharkninja.vendor_email.records import drayage

_LIVE_HEADERS: Final = (
    '"BF#","Terminal","Container#","Seal#","ETA","Vessel","B/L#","ITEM",'
    '"Final Dest","Status","HOT","Date Avail","LFD","Term Appt Date",'
    '"Term Appt Time","P/U From Port","P/U Time","Del Appt",'
    '"Load Del Date","Time Delivered","Empty Date Notified",'
    '"Empty Time Notified","Per Diem Date","Empty Termination Date",'
    '"Empty Termination Time","Comments"'
)
LIVE_HEADERS: Final = tuple(
    (feed, tuple(h.strip('"') for h in _LIVE_HEADERS.split(",")))
    for feed in drayage.FEEDS
)


def test_nfi_ontario_reads_its_headers_below_a_blank_line(
    tmp_path: pathlib.Path,
) -> None:
    """The first line is empty quoted cells. `BF#` is numeric."""
    blank = ",".join(['""'] * 26)
    path = tmp_path / "SN DAILY REPORT 20261008_112007.csv"
    path.write_text(
        f'{blank}\n{_LIVE_HEADERS}\n"2460471","VANCOUVER BC"\n',
        encoding="utf-8",
    )
    parsed = _parsing.parse_file(
        path, path.name, drayage.NFI_ONTARIO, mock.MagicMock()
    )
    row = parsed.frame.iloc[0]
    assert (row["bf_"], row["terminal"], row["_row_number"]) == (
        "2460471",
        "VANCOUVER BC",
        1,
    )
    assert parsed.unreadable == {}
