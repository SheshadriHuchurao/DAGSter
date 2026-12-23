"""This module reads one sheet as text. The header is row 4. The data starts
at row 5. Only empty cells are missing."""

import pathlib
from collections.abc import Collection
from typing import Final

import openpyxl
import pandas as pd

from sharkninja.common import utils

# Rows 1 to 3 hold a title, so the header is row 4.
_HEADER_ROW_INDEX: Final = 3
_NOT_AVAILABLE: Final = "#N/A"


def read_sheet(workbook_path: pathlib.Path, sheet_name: str) -> pd.DataFrame:
    """The data rows of one sheet as text, under its normalized header.
    A column with values but no header has the name `""`.

    Args:
        workbook_path: The workbook.
        sheet_name: The sheet to read.

    Returns:
        The rows, with the header normalized by `normalize_column_name` and
        indexed by their sheet row number.
    """
    sheet = pd.read_excel(
        workbook_path,
        sheet_name=sheet_name,
        header=None,
        skiprows=_HEADER_ROW_INDEX,
        dtype=str,
        keep_default_na=False,
        na_values=[""],
    )
    if sheet.empty:
        return pd.DataFrame()
    header = sheet.iloc[0]
    rows = sheet.iloc[1:]
    blank_header = header.isna() | header.str.strip().eq("")
    kept = ~(blank_header & rows.isna().all()).to_numpy()
    data = rows.loc[:, kept].dropna(how="all")
    # Position 0 is the header, sheet row `_HEADER_ROW_INDEX + 1`.
    data.index = data.index + _HEADER_ROW_INDEX + 1
    data.columns = pd.Index(
        [
            "" if pd.isna(name) else normalize_column_name(name)
            for name in header[kept]
        ]
    )
    return data


def unreadable_cells(
    workbook_path: pathlib.Path,
    sheet_name: str,
    na_allowed: bool = False,
    columns: Collection[str] | None = None,
) -> list[str]:
    """Cells below the header with an Excel error or a formula without a
    result. `na_allowed` accepts `#N/A`. `columns` limits the headers read."""
    values = openpyxl.load_workbook(
        workbook_path, read_only=True, data_only=True
    )
    formulas = openpyxl.load_workbook(workbook_path, read_only=True)
    try:
        header = next(
            values[sheet_name].iter_rows(
                min_row=_HEADER_ROW_INDEX + 1,
                max_row=_HEADER_ROW_INDEX + 1,
                values_only=True,
            ),
            (),
        )
        read = [
            columns is None
            or (
                name is not None
                and normalize_column_name(str(name)) in columns
            )
            for name in header
        ]
        rows = zip(
            values[sheet_name].iter_rows(min_row=_HEADER_ROW_INDEX + 2),
            formulas[sheet_name].iter_rows(min_row=_HEADER_ROW_INDEX + 2),
        )
        return [
            formula.coordinate
            for value_row, formula_row in rows
            for index, (value, formula) in enumerate(
                zip(value_row, formula_row)
            )
            if (columns is None or (index < len(read) and read[index]))
            and (
                (
                    value.data_type == "e"
                    and not (na_allowed and value.value == _NOT_AVAILABLE)
                )
                # A cached empty string reads as `str` with no value.
                or (
                    value.value is None
                    and value.data_type != "str"
                    and formula.data_type == "f"
                )
            )
        ]
    finally:
        values.close()
        formulas.close()


def normalize_column_name(name: str) -> str:
    """A header cell as a Snowflake column name. `snowflake.Client` does not
    quote names, so only lowercase letters, digits and underscores stay."""
    return utils.replace_non_alpha_numeric(
        name.lower(), upper=False, symbol_map={"%": "pct"}
    )
