"""In this module are tests for the FX Rate workbooks."""

import pathlib
import re
from typing import Any, Final

import openpyxl
import pytest

from sharkninja.financial_planning.assets import (
    _sftp_workbook,
    _workbook_reader,
    fx_rate_assumptions,
    landed_cost_assumptions,
)

_SQL_DIR: Final = (
    pathlib.Path(fx_rate_assumptions.__file__).parent.parent / "sql"
)
_SPECS: Final = fx_rate_assumptions.SPECS
_ASSUMPTIONS, _EXCEPTIONS = _SPECS
_HIDDEN_SHEET: Final = "Budget FX Rates Template"
# As delivered, not normalized, so the tests also cover the header mapping.
_DELIVERED_HEADERS: Final = {
    _ASSUMPTIONS.table: [
        "RPT_Month",
        "RPT_YEAR",
        "Purpose",
        "Month",
        "Planning_FX_Rate",
    ],
    _EXCEPTIONS.table: [
        "RPT_Month",
        "RPT_YEAR",
        "Purpose",
        "Supplier",
        "Item_Category",
        "SKU",
        "Month",
        "Planning_FX_Rate_Override",
    ],
}


def test_there_are_two_independent_workbooks() -> None:
    """Tests that every workbook has its own file and table."""
    assert [spec.table for spec in _SPECS] == [
        "fx_rate_assumptions",
        "fx_rate_exceptions",
    ]
    assert len({spec.file_name for spec in _SPECS}) == 2
    assert len(fx_rate_assumptions.ASSETS) == 4 * 2


@pytest.mark.parametrize("spec", _SPECS, ids=lambda spec: spec.table)
def test_the_sql_file_creates_the_spec_table(
    spec: _sftp_workbook.WorkbookSpec,
) -> None:
    """Tests the table columns. The load maps CSV columns to table columns by
    name, so a difference loads a column as NULL."""
    columns = [f"{column} varchar" for column in spec.columns]
    columns += [
        "_loaded_at timestamp_tz NOT NULL",
        "_file_name varchar(255) NOT NULL",
    ]
    body = ",\n".join(f"    {column}" for column in columns)

    assert (_SQL_DIR / f"create_table_{spec.table}.sql").read_text() == (
        f"CREATE TABLE IF NOT EXISTS {spec.table} (\n{body}\n);\n"
    )


@pytest.mark.parametrize("spec", _SPECS, ids=lambda spec: spec.table)
def test_a_pattern_matches_only_its_own_file(
    spec: _sftp_workbook.WorkbookSpec,
) -> None:
    """Tests that the pattern rejects other workbooks, the combined
    workbook, Excel lock files and renamed copies."""
    other_names = [
        *(other.file_name for other in _SPECS if other is not spec),
        *(other.file_name for other in landed_cost_assumptions.SPECS),
        "America Landed Cost Assumptions.xlsx",
        "FX Rate Actuals.xlsx",
        f"~${spec.file_name}",
        f"{spec.file_name}.tmp",
        f"Copy of {spec.file_name}",
        spec.file_name.lower(),
    ]

    assert re.match(spec.file_pattern, spec.file_name)
    assert not [
        name for name in other_names if re.match(spec.file_pattern, name)
    ]


@pytest.mark.parametrize("spec", _SPECS, ids=lambda spec: spec.table)
def test_the_visible_sheet_is_read_and_the_template_is_not(
    tmp_path: pathlib.Path, spec: _sftp_workbook.WorkbookSpec
) -> None:
    """Tests that the delivered header gives the declared columns, from the
    named sheet only. The reader keeps column A, `RPT_Month`."""
    row = ["1", 2024, *range(len(spec.columns) - 2)]
    workbook = _write_workbook(tmp_path / spec.file_name, spec, [row])

    data_frame = _workbook_reader.read_sheet(workbook, spec.sheet_name)

    assert tuple(data_frame.columns) == spec.columns
    assert data_frame.to_numpy().tolist() == [[str(cell) for cell in row]]


def test_an_empty_rpt_month_is_kept(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that an empty `RPT_Month` column loads as NULL.
    Also tests that a rate keeps every digit."""
    workbook = _write_workbook(
        tmp_path / _ASSUMPTIONS.file_name,
        _ASSUMPTIONS,
        [
            [None, 2022, "Budget", "Jan", 6.372023809523809],
            [None, 2022, "Budget", "Feb", 6.9],
        ],
    )

    data_frame = _workbook_reader.read_sheet(workbook, _ASSUMPTIONS.sheet_name)

    assert tuple(data_frame.columns) == _ASSUMPTIONS.columns
    assert data_frame["rpt_month"].isna().all()
    assert data_frame.drop(columns="rpt_month").to_numpy().tolist() == [
        ["2022", "Budget", "Jan", "6.372023809523809"],
        ["2022", "Budget", "Feb", "6.9"],
    ]


def _write_workbook(
    path: pathlib.Path,
    spec: _sftp_workbook.WorkbookSpec,
    rows: list[list[Any]],
) -> pathlib.Path:
    """A workbook in the delivered format. The hidden sheet is first, so a
    read that does not use the sheet name gets the wrong sheet."""
    workbook = openpyxl.Workbook()
    hidden = workbook.active
    assert hidden is not None
    hidden.title = _HIDDEN_SHEET
    hidden.append(["Budget FX Rates"])
    hidden.append([])
    hidden.append([])
    hidden.append(["Year", "Jan", "Feb"])
    hidden.append([2027, 7.1, 7.2])
    hidden.sheet_state = "hidden"
    sheet = workbook.create_sheet(spec.sheet_name)
    sheet.append(["RMB/USD FX Rate"])
    sheet.append(["NOTE: a blank SKU applies to all SKUs."])
    sheet.append([])
    sheet.append(_DELIVERED_HEADERS[spec.table])
    for row in rows:
        sheet.append(row)
    workbook.save(path)
    return path
