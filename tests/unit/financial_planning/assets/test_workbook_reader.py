"""In this module are tests for reading one sheet of a delivered workbook."""

import pathlib
import zipfile

import openpyxl
import pandas as pd
import pytest

from sharkninja.financial_planning.assets import _workbook_reader
from tests.unit.financial_planning.assets import workbook_helpers


def test_a_sheet_is_read_as_text_under_its_normalized_header(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that the title rows, the blank column A and the blank row are
    dropped. Values stay as delivered text, and group blanks stay NULL."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )

    data_frame = _workbook_reader.read_sheet(workbook, workbook_helpers.SHEET)

    assert tuple(data_frame.columns) == workbook_helpers.COLUMNS
    assert data_frame["tariff_code"].iloc[0] == "8508110000"
    assert pd.isna(data_frame["tariff_code"].iloc[1])
    assert data_frame["tariff_code"].iloc[2] == "850811"
    assert data_frame["region"].tolist() == ["NA", "EU", "NA"]
    assert data_frame["rate_in_pct"].tolist() == ["0.25", "0.1", "0"]
    assert data_frame["product"].isna().tolist() == [False, True, False]


def test_a_column_with_a_header_is_kept_when_it_has_no_values(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that column A is kept when its header cell has a name."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        ["RPT_Month", "Product"],
        [[None, "Fryer"], [None, "Vacuum"]],
    )

    data_frame = _workbook_reader.read_sheet(workbook, workbook_helpers.SHEET)

    assert list(data_frame.columns) == ["rpt_month", "product"]
    assert data_frame["rpt_month"].isna().all()


def test_a_column_with_values_but_no_header_is_kept_unnamed(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that values under a blank header are kept, so that the column
    check fails instead of the values being lost."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        [None, "Product", None],
        [[None, "Fryer", "stray"]],
    )

    data_frame = _workbook_reader.read_sheet(workbook, workbook_helpers.SHEET)

    assert list(data_frame.columns) == ["product", ""]


def test_a_header_only_sheet_has_columns_and_no_rows(
    tmp_path: pathlib.Path,
) -> None:
    """Tests a sheet that has a header and no data rows."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME, workbook_helpers.HEADER, []
    )

    data_frame = _workbook_reader.read_sheet(workbook, workbook_helpers.SHEET)

    assert data_frame.empty
    assert tuple(data_frame.columns) == workbook_helpers.COLUMNS


def test_a_sheet_without_a_header_is_empty(tmp_path: pathlib.Path) -> None:
    """Tests a sheet that has only its title rows."""
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    assert sheet is not None
    sheet.title = workbook_helpers.SHEET
    sheet.append(["EXAMPLE TITLE"])
    workbook.save(tmp_path / workbook_helpers.FILE_NAME)

    data_frame = _workbook_reader.read_sheet(
        tmp_path / workbook_helpers.FILE_NAME, workbook_helpers.SHEET
    )

    assert data_frame.empty
    assert not list(data_frame.columns)


def test_a_missing_sheet_raises(tmp_path: pathlib.Path) -> None:
    """Tests that a workbook without the named sheet is not read."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )

    with pytest.raises(ValueError, match="not found"):
        _workbook_reader.read_sheet(workbook, "Another Sheet")


@pytest.mark.parametrize(
    ("header", "column"),
    [
        ("Royalty in USD/unit", "royalty_in_usd_unit"),
        ("SubCategory (if needed)", "subcategory_if_needed"),
        ("Factory Cost\nLower Bound", "factory_cost_lower_bound"),
        ("Tariff Rate in %", "tariff_rate_in_pct"),
        ("Base Duty\n", "base_duty"),
        (
            "US Tariff, Section 301  | \n(25% L 1–3, 7.5% L 4A) \nCN imports",
            "us_tariff_section_301_25_pct_l_1_3_7_5_pct_l_4a_cn_imports",
        ),
        ("Origin\nCN, HK, TH, ID", "origin_cn_hk_th_id"),
        ("RPT_Month", "rpt_month"),
    ],
)
def test_normalize_column_name(header: str, column: str) -> None:
    """Tests that a header becomes a valid, unquoted Snowflake column."""
    assert _workbook_reader.normalize_column_name(header) == column


@pytest.mark.parametrize(
    ("cell", "unreadable"),
    [
        ("#N/A", ["B5"]),
        ("=C5&D5", ["B5"]),
        ("Fryer", []),
    ],
    ids=["an Excel error", "a formula without its result", "a value"],
)
def test_unreadable_cells(
    tmp_path: pathlib.Path, cell: str, unreadable: list[str]
) -> None:
    """Tests that an Excel error or a formula saved without its result is
    found, because pandas reads both as an empty cell."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        [[None, cell, 1, 0.25, "NA"]],
    )

    assert (
        _workbook_reader.unreadable_cells(workbook, workbook_helpers.SHEET)
        == unreadable
    )


@pytest.mark.parametrize(
    ("cell", "unreadable"),
    [("#N/A", []), ("#REF!", ["B5"]), ("=C5&D5", ["B5"])],
    ids=["a #N/A", "another Excel error", "a formula without its result"],
)
def test_unreadable_cells_with_na_allowed(
    tmp_path: pathlib.Path, cell: str, unreadable: list[str]
) -> None:
    """Tests that an allowed `#N/A` is not reported. Other Excel errors and
    formulas saved without a result are still reported."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        [[None, cell, 1, 0.25, "NA"]],
    )

    assert (
        _workbook_reader.unreadable_cells(
            workbook, workbook_helpers.SHEET, na_allowed=True
        )
        == unreadable
    )


def test_a_sheet_is_indexed_by_its_sheet_row_number(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that each row keeps its sheet row number, also after a blank
    row. The header is row 4, so the data starts at row 5."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        workbook_helpers.HEADER,
        workbook_helpers.ROWS,
    )

    assert list(
        _workbook_reader.read_sheet(workbook, workbook_helpers.SHEET).index
    ) == [5, 6, 8]


def test_unreadable_cells_in_other_columns_are_not_reported(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that the reader checks only the cells under the given columns."""
    workbook = workbook_helpers.write_workbook(
        tmp_path / workbook_helpers.FILE_NAME,
        [*workbook_helpers.HEADER, "Check"],
        [[None, "#REF!", 1, 0.25, "NA", "#REF!"]],
    )

    assert _workbook_reader.unreadable_cells(
        workbook, workbook_helpers.SHEET, columns=("tariff_code", "check")
    ) == ["F5"]


def test_a_formula_with_an_empty_string_result_is_readable(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a formula with an empty-string result is not reported.
    openpyxl saves no formula results, so the test edits the XML."""
    plain = workbook_helpers.write_workbook(
        tmp_path / "plain.xlsx",
        workbook_helpers.HEADER,
        [[None, '=IF(1,"","")', 1, 0.25, "NA"]],
    )
    patched = tmp_path / "patched.xlsx"
    with zipfile.ZipFile(plain) as source, zipfile.ZipFile(
        patched, "w"
    ) as target:
        for item in source.infolist():
            content = source.read(item.filename)
            if item.filename == "xl/worksheets/sheet1.xml":
                content = content.replace(
                    b'<c r="B5"><f>IF(1,"","")</f><v />',
                    b'<c r="B5" t="str"><f>IF(1,"","")</f><v></v>',
                )
            target.writestr(item, content)

    assert _workbook_reader.unreadable_cells(
        plain, workbook_helpers.SHEET
    ) == ["B5"]
    assert not _workbook_reader.unreadable_cells(
        patched, workbook_helpers.SHEET
    )
