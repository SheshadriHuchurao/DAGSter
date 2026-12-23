"""Unit tests for the Oracle ATP table DDL scripts."""

import pathlib
import re

import pytest

from sharkninja.oracle_atp import _constants

_SQL_DIR = (
    pathlib.Path(__file__).parents[3] / "sharkninja" / "oracle_atp" / "sql"
)
_BASE_TABLES = [
    name
    for name in _constants.ORACLE_TABLE_NAMES
    if name not in _constants.RELATIONS_HAVING_PRIMARY_KEY
]


def _column_types(table_name: str) -> dict[str, str]:
    """The table's column names and types, in declared order."""
    ddl = (_SQL_DIR / f"create_table_{table_name.lower()}.sql").read_text()
    body = ddl[ddl.index("(") + 1 : ddl.rindex(")")]
    columns = {}
    for line in body.splitlines():
        match = re.match(r"\s*(\w+)\s+(\w+)", line)
        if match:
            columns[match.group(1).upper()] = match.group(2).upper()
    return columns


@pytest.mark.parametrize("table_name", _constants.ORACLE_TABLE_NAMES)
def test_every_relation_has_a_ddl(table_name: str) -> None:
    """The Snowflake client creates each table from this file."""
    assert (_SQL_DIR / f"create_table_{table_name.lower()}.sql").is_file()


@pytest.mark.parametrize("table_name", _BASE_TABLES)
def test_base_table_ends_with_load_columns(table_name: str) -> None:
    """COPY INTO fills columns by position and fills the last two itself."""
    assert list(_column_types(table_name))[-2:] == [
        "_LOADED_AT",
        "_FILE_NAME",
    ]


@pytest.mark.parametrize(
    "table_name,column", _constants.TIMESTAMP_WATERMARK_COLUMNS.items()
)
def test_timestamp_watermark_column_keeps_time(
    table_name: str, column: str
) -> None:
    """A DATE column would drop the time and break the high-water mark."""
    assert _column_types(table_name)[column] == "TIMESTAMP_NTZ"
