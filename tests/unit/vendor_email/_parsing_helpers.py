"""Feeds and files shared by the parsing tests."""

import io
import pathlib
import zipfile
from typing import Final
from unittest import mock

import openpyxl

from sharkninja.vendor_email import _feeds
from tests.unit.vendor_email import _helpers

LOGGER: Final = mock.MagicMock()
CSV_FEED: Final = _helpers.feed(
    file_format="csv",
    attachment_globs=("pick slip_*.csv",),
    columns=(
        _feeds.Column("pick_slip", name="pickslip"),
        _feeds.Column("units", "NUMBER(38,0)", optional=True),
        _feeds.Column("city", optional=True),
    ),
)
ZIP_FEED: Final = CSV_FEED._replace(
    file_format="zip",
    attachment_globs=("pick slips_*.zip",),
    member_format="csv",
    member_globs=("report_*.csv",),
)


def write(tmp_path: pathlib.Path, name: str, content: bytes) -> pathlib.Path:
    """A delivered file with exactly these bytes."""
    path = tmp_path / name
    path.write_bytes(content)
    return path


def workbook(
    tmp_path: pathlib.Path, sheet: str, rows: list[list[object]]
) -> pathlib.Path:
    """An xlsx workbook with one sheet holding these rows."""
    book = openpyxl.Workbook()
    worksheet = book.active
    assert worksheet is not None
    worksheet.title = sheet
    for row in rows:
        worksheet.append(row)
    path = tmp_path / "delivery.xlsx"
    book.save(path)
    return path


def truncated_sheet_xlsx() -> bytes:
    """An xlsx whose zip is intact but whose first sheet's XML stops
    mid-element, as a workbook damaged before it was zipped is."""
    rows: list[list[object]] = [["Pick Slip", "Units"]]
    rows.extend([f"P{index}", index] for index in range(50))
    whole = io.BytesIO(workbook_bytes(rows))
    damaged = io.BytesIO()
    with (
        zipfile.ZipFile(whole) as source,
        zipfile.ZipFile(damaged, "w") as target,
    ):
        for member in source.infolist():
            content = source.read(member)
            if member.filename == "xl/worksheets/sheet1.xml":
                content = content[: len(content) // 2]
            target.writestr(member, content)
    return damaged.getvalue()


def workbook_bytes(rows: list[list[object]]) -> bytes:
    """An xlsx workbook's bytes, one sheet holding these rows."""
    book = openpyxl.Workbook()
    worksheet = book.active
    assert worksheet is not None
    for row in rows:
        worksheet.append(row)
    buffer = io.BytesIO()
    book.save(buffer)
    return buffer.getvalue()
