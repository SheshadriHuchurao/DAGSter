"""Tests for the header aliases a region applies when reading a workbook.

An alias exists because a header the table does not declare is dropped by
the COPY, so each rule here guards a way the money could still go missing.
"""

import logging
import pathlib
from typing import Final

import pandas as pd
import pytest

from sharkninja.seko import _constants
from sharkninja.seko.assets import _common

_LOGGER = logging.getLogger(__name__)

_ACCOUNT: Final = "TEST00000ORD"


@pytest.fixture(autouse=True)
def _account(monkeypatch: pytest.MonkeyPatch) -> None:
    """The account every workbook is checked against before parsing."""
    monkeypatch.setenv(_constants.ACCOUNT_NUMBER_VAR, _ACCOUNT)


@pytest.mark.parametrize("region", _constants.REGIONS)
def test_every_alias_lands_on_a_declared_charge_column(
    region: _constants.Region,
) -> None:
    """An alias aimed at a column the table does not declare would be
    dropped by the COPY exactly as the header it replaced was, with every
    check still reading the frame as complete."""
    declared = _common.numeric_columns(region.table_name)
    for _, target in region.header_aliases:
        assert target in declared


def test_a_new_spelling_of_a_charge_reaches_its_column(
    tmp_path: pathlib.Path,
) -> None:
    """Invoice 00206463 billed its beyond charge as `Beyond
    Delivery/Pickup`, which the COPY dropped. Parsing is only given a
    region's aliases by `parse_workbook`, so going through it is what
    proves the charge reaches `beyond_delivery` in production."""
    path = tmp_path / "invoice.xlsx"
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        pd.DataFrame(
            [
                ["Manifest Summary For:"],
                [f"ACCT# {_ACCOUNT}"],
                ["Manifest Date"],
                ["2026-10-02"],
            ]
        ).to_excel(
            writer, sheet_name="NAFF SUMMARY", index=False, header=False
        )
        pd.DataFrame(
            {
                "Shipper Reference": ["SN1"],
                "Freight": ["265"],
                "Beyond Delivery/Pickup": ["50"],
                "Subtotal": ["315"],
                "Total Charge": ["355.95"],
            }
        ).to_excel(writer, sheet_name="Invoice Detail", index=False)
    frame = _common.parse_workbook(_LOGGER, path, _constants.CANADA)
    assert "beyond_delivery_pickup" not in frame.columns
    assert frame["beyond_delivery"].iloc[0] == 50
