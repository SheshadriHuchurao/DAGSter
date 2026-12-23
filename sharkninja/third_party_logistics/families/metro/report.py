"""In this module is how a Metro CSV is read."""

import collections
import csv
import io
import logging
import pathlib
import re
from typing import Final, Union

import pandas as pd

import dagster
from sharkninja.third_party_logistics.assets import _report_columns
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)

# Added to pandas' own NULL markers (`NA`, `NULL`, a blank...), which the
# deprecated pipeline read with; this is Snowflake's default `NULL_IF`.
_NULL_MARKER: Final = r"\N"

# A value the deprecated pipeline wrote unquoted, so `TRIM_SPACE` trimmed.
_QUOTED_WHEN_WRITTEN: Final = re.compile(r'[",\r\n]')

# A preamble is a title, blank rows and a banner; a file without a header
# in its first ten rows fails rather than being scanned to the end.
_MAXIMUM_PREAMBLE_ROWS: Final = 10

_NOT_ALPHANUMERIC: Final = re.compile(r"[^0-9a-z$]+")


def read_report(
    logger: Union[logging.Logger, dagster.DagsterLogManager],
    file_path: pathlib.Path,
    config: metro_constants.MetroReportConfig,
) -> pd.DataFrame:
    """One delivered CSV, all text, under the table's column names, with
    NULLs and spaces as the deprecated load stored them. The file is read
    and decoded once.

    Raises:
        ValueError: When no header is found, a row is wider than it, or two
          headers name one column.
    """
    text = decode(file_path.read_bytes())
    rows = list(csv.reader(io.StringIO(text, newline="")))
    header_line = header_row(rows, config.header, file_path.name)
    _check_no_row_is_wider_than_the_header(rows, header_line, file_path.name)
    # pandas renames a repeated header (`Item #.1`), so clashes are checked
    # on the header as delivered.
    column_names(
        [header for header in rows[header_line] if header.strip()], config
    )
    data_frame = pd.read_csv(
        io.StringIO(text, newline=""),
        skiprows=header_line,
        dtype=str,
        na_values=[_NULL_MARKER],
    )
    data_frame.columns = pd.Index(
        column_names([str(column) for column in data_frame.columns], config)
    )
    data_frame = data_frame.apply(
        lambda column: column.map(_trimmed, na_action="ignore")
    )
    logger.info(
        f"Read {len(data_frame)} rows and "
        f"{len(data_frame.columns)} columns from `{file_path.name}`"
    )
    return data_frame


def decode(content: bytes) -> str:
    """UTF-8, else Windows-1252 as the deprecated pipeline fell back to."""
    try:
        return content.decode("utf-8-sig")
    except UnicodeDecodeError:
        return content.decode("windows-1252")


def column_names(
    headers: list[str], config: metro_constants.MetroReportConfig
) -> list[str]:
    """The table's column for each delivered header.

    Raises:
        ValueError: When two headers name one column, which would load one
          of them into the other's place.
    """
    names = [column_name(header, config) for header in headers]
    clashes = [
        name for name, count in collections.Counter(names).items() if count > 1
    ]
    if clashes:
        raise ValueError(f"Several headers of {headers} name {clashes}")
    return names


def column_name(header: str, config: metro_constants.MetroReportConfig) -> str:
    """A delivered header as the table's column, whatever its case or
    spacing."""
    # `Discrepancy$` and `Discrepancy  $` are `discrepancy $`.
    lowered = re.sub(r"\s*\$\s*", " $", " ".join(header.lower().split()))
    lowered = lowered.strip()
    if lowered in config.header.renames:
        return config.header.renames[lowered]
    squashed = _NOT_ALPHANUMERIC.sub("", lowered)
    return next(
        (
            column
            for column in config.columns
            if column.replace("_", "") == squashed
        ),
        _report_columns.normalize_column_name(header),
    )


def header_row(
    rows: list[list[str]], header: metro_constants.Header, file_name: str
) -> int:
    """The zero-based row the header is on; a preamble's length varies.

    Raises:
        ValueError: When no row near the top starts with the header.
    """
    for number, row in enumerate(rows[:_MAXIMUM_PREAMBLE_ROWS]):
        if row and row[0].strip().lower() == header.first_column:
            return number
    raise ValueError(
        f"No row of `{file_name}` starts with `{header.first_column}`"
    )


def _trimmed(value: str) -> str:
    """A value as the deprecated load stored it: trimmed unless it holds a
    quote, comma or line break, which kept it quoted past `TRIM_SPACE`."""
    return value if _QUOTED_WHEN_WRITTEN.search(value) else value.strip()


def _check_no_row_is_wider_than_the_header(
    rows: list[list[str]], header_line: int, file_name: str
) -> None:
    """Fails on a row wider than the header, e.g. from an unquoted comma,
    which pandas would otherwise shift into the index or drop.

    Raises:
        ValueError: When a row has more fields than the header.
    """
    width = len(rows[header_line])
    for number, row in enumerate(
        rows[header_line + 1 :], start=header_line + 2
    ):
        if len(row) > width:
            raise ValueError(
                f"Row {number} of `{file_name}` has {len(row)} fields, "
                f"more than the header's {width}"
            )
