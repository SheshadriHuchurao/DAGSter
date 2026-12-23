"""Shared fixtures for DTC pricing asset unit tests."""

import openpyxl
import pytest

from sharkninja.dtc_pricing import _constants
from sharkninja.dtc_pricing.assets import _extraction

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.fixture
def sample_workbook() -> openpyxl.Workbook:
    """Creates a workbook that mimics the real spreadsheet layout."""
    workbook = openpyxl.Workbook()
    worksheet = workbook.active
    assert worksheet
    worksheet.title = "Shark 2026 NPs"
    worksheet.append([""] * 13)
    worksheet.append(["Preface"] * 13)
    header = [
        "Count",
        "SKU status",
        "Placeholder1",
        "Placeholder2",
        "Placeholder3",
        "Placeholder4",
        "Placeholder5",
        "Placeholder6",
        _constants.SKU,
        "Site SKU",
        "2026-01-01 00:00:00",
        "Not a date column",
        "2026-01-02 00:00:00",
    ]
    worksheet.append(header)

    worksheet.append(
        [1, "Active", "", "", "", "", "", "", "SKU1", "SKU1A", 10, 10, 12]
    )
    worksheet.cell(row=4, column=11).fill = openpyxl.styles.PatternFill(
        patternType="solid",
        fgColor=_extraction._EXCLUDED_THEME_COLOR,
    )

    worksheet.append(
        [1, "Removed", "", "", "", "", "", "", "SKU2", "SKU2B", 5, 5, 5]
    )

    worksheet.append(
        [1, "Active", "", "", "", "", "", "", "", "Unused", 9, 9, 9]
    )

    worksheet.append(
        [
            1,
            "Active",
            "",
            "",
            "",
            "",
            "",
            "",
            "SKU3 ",
            " SKU3Z ",
            "$15.00",
            "",
            "$17.00",
        ]
    )

    return workbook
