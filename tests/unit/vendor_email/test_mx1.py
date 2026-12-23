"""Tests DHL MX1's snapshot feed against its live header of 2026-09-02
and 2026-10-08, and its stopped cycle count feed."""

import pathlib
from typing import Final
from unittest import mock

import pandas as pd
import pytest

from sharkninja.vendor_email import _parsing
from sharkninja.vendor_email.records import mx1
from tests.unit.vendor_email import _helpers

_LIVE_HEADERS: Final = (
    "Storage Location",
    "Storage_Zone",
    "Load Number/HU",
    "Part Number/Material",
    "Description",
    "Lote",
    "Pedimento",
    "Unit Quantity",
    "Inventory Status",
    "Stocking unite of measure",
    "Received Date",
    "Aging",
    "Area Code",
)
# No cycle count file survives, so these are the legacy table's columns.
_CYCLE_COUNT_HEADERS: Final = tuple(
    column.header for column in mx1.CYCLE_COUNT.columns
)
LIVE_HEADERS: Final = (
    (mx1.FEED, _LIVE_HEADERS),
    (mx1.CYCLE_COUNT, _CYCLE_COUNT_HEADERS),
)


@pytest.mark.parametrize(
    "sheet", ("Snapshot Inventory", "Snapshot Inventory 2")
)
def test_both_sheet_names_are_read(tmp_path: pathlib.Path, sheet: str) -> None:
    """DHL renamed the sheet when it renamed the file."""
    path = tmp_path / "Snapshot+Inventory+2.xlsx"
    pd.DataFrame(
        [
            ["A-01", "Z1", "HU1", "SKU1", "Fan", "L1", "P1", 12]
            + ["Disponible", "EA", "2026-09-01", "5", "MX"]
        ],
        columns=list(_LIVE_HEADERS),
    ).to_excel(path, sheet_name=sheet, index=False)
    parsed = _parsing.parse_file(path, path.name, mx1.FEED, mock.MagicMock())
    assert (parsed.sheet, parsed.frame.loc[0, "unit_quantity"]) == (
        sheet,
        "12",
    )


def test_the_cycle_count_reads_its_sheet_and_routes_on_its_alias(
    tmp_path: pathlib.Path,
) -> None:
    """The legacy file's sheet name ends in a space. The parser drops it."""
    path = tmp_path / "Conteos+Ciclicos+.xlsx"
    pd.DataFrame(
        [["SKU1"] + ["1"] * 17], columns=list(_CYCLE_COUNT_HEADERS)
    ).to_excel(path, sheet_name="Conteos Ciclicos ", index=False)
    parsed = _parsing.parse_file(
        path, path.name, mx1.CYCLE_COUNT, mock.MagicMock()
    )
    assert parsed.frame.loc[0, "part_description"] == "SKU1"
    decision = _helpers.decide(
        "score-noreply@dhl.com",
        ("smarketing+mx1b2bcycle@sharkninja.com",),
        "Conteos+Ciclicos+.xlsx",
    )
    assert (decision.action, decision.feed) == ("load", mx1.CYCLE_COUNT)
