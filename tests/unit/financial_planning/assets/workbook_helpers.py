"""In this module is a workbook in the format the finance SFTP site
delivers. The reader tests and the asset chain tests use it."""

import pathlib
from typing import Any, Final

import openpyxl

FILE_NAME: Final = "Example Workbook.xlsx"
SHEET: Final = "Example"
COLUMNS: Final = ("product", "tariff_code", "rate_in_pct", "region")
HEADER: Final[list[Any]] = [
    None,
    "Product",
    "Tariff Code ",
    "Rate\nin %",
    "Region",
]
ROWS: Final[list[list[Any]]] = [
    [None, "Fryer", 8508110000, 0.25, "NA"],
    [None, None, None, 0.1, "EU"],
    [None, None, None, None, None],
    [None, "Vacuum", "850811", 0, "NA"],
]


def write_workbook(
    path: pathlib.Path,
    header: list[Any],
    rows: list[list[Any]],
    title: str = "EXAMPLE TITLE",
) -> pathlib.Path:
    """A workbook in the delivered format. It has a title in rows 1 to 3, the
    header in row 4, the data from row 5, and a second, hidden sheet."""
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    assert sheet is not None
    sheet.title = SHEET
    sheet.append([title])
    sheet.append(["A subtitle"])
    sheet.append([])
    sheet.append(header)
    for row in rows:
        sheet.append(row)
    hidden = workbook.create_sheet("Template")
    hidden.append(["not", "read"])
    hidden.sheet_state = "hidden"
    workbook.save(path)
    return path
