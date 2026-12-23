"""In this module are tests for the Landed Cost Assumptions workbooks."""

import pathlib
import re
from typing import Final

import pytest

from sharkninja.financial_planning.assets import (
    _sftp_workbook,
    landed_cost_assumptions,
)

_SQL_DIR: Final = (
    pathlib.Path(landed_cost_assumptions.__file__).parent.parent / "sql"
)
_SYSTEM_COLUMNS: Final = (
    "_loaded_at timestamp_tz NOT NULL",
    "_file_name varchar(255) NOT NULL",
)
_COMBINED_WORKBOOK: Final = "America Landed Cost Assumptions.xlsx"
_SPECS: Final = landed_cost_assumptions.SPECS


def test_there_are_thirteen_independent_workbooks() -> None:
    """Tests that every workbook has its own file and table."""
    assert len(_SPECS) == 13
    assert len({spec.table for spec in _SPECS}) == 13
    assert len({spec.file_name for spec in _SPECS}) == 13
    assert all(spec.table.startswith("landed_cost_") for spec in _SPECS)
    assert len(landed_cost_assumptions.ASSETS) == 4 * 13


@pytest.mark.parametrize("spec", _SPECS, ids=lambda spec: spec.table)
def test_the_sql_file_declares_the_spec_columns(
    spec: _sftp_workbook.WorkbookSpec,
) -> None:
    """Tests the table columns. The load maps CSV columns to table columns
    by name, so a difference loads a column as NULL."""
    sql = (_SQL_DIR / f"create_table_{spec.table}.sql").read_text()
    body = re.search(
        rf"CREATE TABLE IF NOT EXISTS {spec.table} \((.*)\);", sql, re.DOTALL
    )
    assert body is not None
    columns = [line.strip() for line in body.group(1).split(",\n")]

    assert columns == [
        *(f"{column} varchar" for column in spec.columns),
        *(["_row_number number NOT NULL"] if spec.keeps_row_number else []),
        *_SYSTEM_COLUMNS,
    ]


def test_only_the_grouped_duties_keep_the_row_number() -> None:
    """Tests that a sheet keeps its sheet row number when a blank cell means
    "as the row above"."""
    assert {spec.table for spec in _SPECS if spec.keeps_row_number} == {
        "landed_cost_canada_duties_non_fg",
        "landed_cost_canada_specific_duties",
        "landed_cost_mexico_specific_duties",
    }


def test_only_mexico_duties_non_fg_loads_na_as_null() -> None:
    """Tests that a `#N/A` fails every other workbook's load."""
    assert {spec.table for spec in _SPECS if spec.na_loads_as_null} == {
        "landed_cost_mexico_duties_non_fg"
    }


@pytest.mark.parametrize("spec", _SPECS, ids=lambda spec: spec.table)
def test_a_pattern_matches_only_its_own_file(
    spec: _sftp_workbook.WorkbookSpec,
) -> None:
    """Tests that a sensor never starts a run for another workbook, the
    combined workbook, an Excel lock file or a renamed copy."""
    other_names = [
        *(other.file_name for other in _SPECS if other is not spec),
        _COMBINED_WORKBOOK,
        f"~${spec.file_name}",
        f"{spec.file_name}.tmp",
        f"Copy of {spec.file_name}",
        spec.file_name.lower(),
    ]

    assert re.match(spec.file_pattern, spec.file_name)
    assert not [
        name for name in other_names if re.match(spec.file_pattern, name)
    ]


def test_the_sheet_is_named_for_the_file() -> None:
    """Tests that each workbook's sheet has the name of its file, as
    delivered."""
    assert all(
        spec.sheet_name == pathlib.Path(spec.file_name).stem for spec in _SPECS
    )
