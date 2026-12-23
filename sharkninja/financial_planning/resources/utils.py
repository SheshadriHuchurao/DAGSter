"""common util resources for financial planning projects"""

import re
from typing import Any, Optional

import pandas as pd


def get_year_from_file_name(file_name: str) -> Optional[int]:
    """extract year from the file"""
    match = re.search(r"\b(\d{4})\b", file_name)
    return int(match.group(1)) if match else None


def drop_first_blank_column(df: Any) -> Any:
    """Return df with the first column removed if it has an empty header."""
    try:
        col_list = getattr(df, "columns", None)

        if col_list is None or len(col_list) == 0:
            return df

        first_column_name = col_list[0]
        first_column_series = df.iloc[:, 0]

        is_col_name_blank = (
            isinstance(first_column_name, str)
            and first_column_name.strip() == ""
        )

        is_all_na = False
        try:
            is_all_na = bool(first_column_series.isna().all())
        except Exception:  # pylint: disable=broad-exception-caught
            is_all_na = False

        if is_col_name_blank or is_all_na:
            return df.iloc[:, 1:]
        return df
    except Exception:  # pylint: disable=broad-exception-caught
        return df


def _posix(s: str) -> str:
    """common function for posix"""
    return s.replace("\\", "/")


def normalize_columns(columns: pd.Index) -> pd.Index:
    """Normalize column names to lowercase + snake-like spacing."""
    return columns.str.lower().str.replace(r"\s+", " ", regex=True).str.strip()
