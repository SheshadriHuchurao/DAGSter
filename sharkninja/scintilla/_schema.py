"""Snowflake columns for a Walmart table, from its Delta schema."""

import re
from typing import NamedTuple, Optional

from sharkninja.common import utils

_DECIMAL_PATTERN = re.compile(r"decimal\((\d+),\s*(\d+)\)")
_SNOWFLAKE_TYPES: dict[str, str] = {
    "string": "VARCHAR",
    # Each Delta integer fits NUMBER(38,0). A wider integer needs no change.
    "integer": "NUMBER(38,0)",
    "long": "NUMBER(38,0)",
    "short": "NUMBER(38,0)",
    "byte": "NUMBER(38,0)",
    "boolean": "BOOLEAN",
    "double": "FLOAT",
    "float": "FLOAT",
    "date": "DATE",
    # A Delta timestamp is UTC. The Parquet file carries no zone.
    # TIMESTAMP_TZ would shift the value to the session zone. NTZ keeps UTC.
    "timestamp": "TIMESTAMP_NTZ",
    "timestamp_ntz": "TIMESTAMP_NTZ",
    "binary": "BINARY",
}
_COMPLEX_TYPE = "VARIANT"
_NUMBER_PATTERN = re.compile(r"NUMBER\((\d+),(\d+)\)")
# information_schema reports VARCHAR as TEXT.
_REPORTED_TYPES: dict[str, str] = {"VARCHAR": "TEXT"}
# A column type as information_schema reports it: type, precision, scale.
ColumnType = tuple[str, Optional[int], Optional[int]]
PIPELINE_COLUMNS: frozenset[str] = frozenset(
    {"RAW_DATA", "_TABLE_VERSION", "_SOURCE_FILE", "_LOADED_AT"}
)
# The whole Walmart row. dbt drops it when it stages the table.
RAW_NAME = "raw_data"
RAW_DEFINITION = f"{RAW_NAME} VARIANT"
RAW_SELECT = f"$1 AS {RAW_NAME}"


class Column(NamedTuple):
    """A Walmart column: its Delta name, and its Delta type or "complex"."""

    name: str
    delta_type: str

    @property
    def snowflake_name(self) -> str:
        """The upper-case name, quoted so that a keyword stays a name."""
        return utils.quote_snowflake_identifier(self.name.upper())

    @property
    def snowflake_type(self) -> str:
        """The Snowflake type that holds every value of the Delta type."""
        if self.delta_type in _SNOWFLAKE_TYPES:
            return _SNOWFLAKE_TYPES[self.delta_type]
        decimal = _DECIMAL_PATTERN.fullmatch(self.delta_type)
        if decimal:
            return f"NUMBER({decimal[1]},{decimal[2]})"
        return _COMPLEX_TYPE

    @property
    def definition(self) -> str:
        """The column definition for CREATE TABLE or ALTER TABLE."""
        return f"{self.snowflake_name} {self.snowflake_type}"

    @property
    def select(self) -> str:
        """The expression that reads the column from a staged Parquet row."""
        path = utils.quote_snowflake_identifier(self.name)
        return f"$1:{path}::{self.snowflake_type} AS {self.snowflake_name}"


def check_names(table: str, columns: tuple[Column, ...]) -> None:
    """An error if a Walmart column has the name of a pipeline column."""
    clashes = sorted(
        column.name
        for column in columns
        if column.name.upper() in PIPELINE_COLUMNS
    )
    if clashes:
        raise ValueError(
            f"{table} has column(s) {', '.join(clashes)}, which the pipeline "
            f"uses for its own columns."
        )


def type_change(column: Column, existing: ColumnType) -> str:
    """The change for a Walmart column: "same", "widen" or "conflict".

    Widen: more digits at the same scale. Conflict: a value could change.
    """
    reported, precision, scale = existing
    if reported == _COMPLEX_TYPE:
        return "same"
    number = _NUMBER_PATTERN.fullmatch(column.snowflake_type)
    if number is None:
        wanted = _REPORTED_TYPES.get(
            column.snowflake_type, column.snowflake_type
        )
        return "same" if wanted == reported else "conflict"
    if reported != "NUMBER" or precision is None or scale is None:
        return "conflict"
    new_precision, new_scale = int(number[1]), int(number[2])
    if new_scale == scale:
        return "same" if new_precision <= precision else "widen"
    fits = scale > new_scale and precision - scale >= new_precision - new_scale
    return "same" if fits else "conflict"


def describe(existing: ColumnType) -> str:
    """A table column type for a message, for example NUMBER(18,2)."""
    reported, precision, scale = existing
    return (
        reported if precision is None else f"{reported}({precision},{scale})"
    )


def missing_from(
    columns: tuple[Column, ...], existing: set[str]
) -> tuple[Column, ...]:
    """The Walmart columns that the Snowflake table does not have yet."""
    return tuple(
        column for column in columns if column.name.upper() not in existing
    )


def vanished_from(
    columns: tuple[Column, ...], existing: set[str]
) -> list[str]:
    """The table columns that Walmart no longer sends, pipeline ones aside."""
    current = {column.name.upper() for column in columns}
    return sorted(
        name.lower() for name in existing - current - PIPELINE_COLUMNS
    )
