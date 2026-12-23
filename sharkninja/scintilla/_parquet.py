"""Preparation of a Walmart Parquet file before it goes to S3."""

import pathlib
import re
from typing import NamedTuple, Optional

import pyarrow
import pyarrow.parquet

from . import _constants

_DECIMAL_PATTERN = re.compile(r"decimal\((\d+),\s*(\d+)\)")
_PRIMITIVE_TYPES: dict[str, pyarrow.DataType] = {
    "string": pyarrow.string(),
    "date": pyarrow.date32(),
    "long": pyarrow.int64(),
    "integer": pyarrow.int32(),
    "short": pyarrow.int16(),
    "byte": pyarrow.int8(),
    "boolean": pyarrow.bool_(),
    "double": pyarrow.float64(),
    "float": pyarrow.float32(),
}


class PreparedFile(NamedTuple):
    """The rows written, and the change data feed rows removed."""

    rows: int
    change_rows_dropped: int


def prepare(
    source: pathlib.Path,
    destination: pathlib.Path,
    partition_values: dict[str, Optional[str]],
    partition_types: dict[str, str],
) -> PreparedFile:
    """Row counts for a load-ready copy of ``source``.

    The copy excludes change rows. It includes partition columns that exist
    only in the file list.
    """
    table = pyarrow.parquet.read_table(source)
    table, dropped = _without_change_rows(table)
    for column, raw_value in partition_values.items():
        if column not in table.column_names:
            arrow_type = _arrow_type(partition_types.get(column, "string"))
            values = pyarrow.array(
                [raw_value] * table.num_rows, pyarrow.string()
            ).cast(arrow_type)
            table = table.append_column(column, values)
    pyarrow.parquet.write_table(table, destination)
    return PreparedFile(rows=table.num_rows, change_rows_dropped=dropped)


def _without_change_rows(table: pyarrow.Table) -> tuple[pyarrow.Table, int]:
    """The table without change rows and columns, and the rows removed."""
    keep = [True] * table.num_rows
    if _constants.IS_CDC_COLUMN in table.column_names:
        is_cdc = table[_constants.IS_CDC_COLUMN].to_pylist()
        keep = [k and not flag for k, flag in zip(keep, is_cdc)]
    if _constants.CHANGE_TYPE_COLUMN in table.column_names:
        change_types = table[_constants.CHANGE_TYPE_COLUMN].to_pylist()
        keep = [k and kind is None for k, kind in zip(keep, change_types)]
    kept = table.filter(pyarrow.array(keep, pyarrow.bool_()))
    dropped = table.num_rows - kept.num_rows
    change_columns = [
        name
        for name in (_constants.IS_CDC_COLUMN, _constants.CHANGE_TYPE_COLUMN)
        if name in kept.column_names
    ]
    return kept.drop_columns(change_columns), dropped


def _arrow_type(delta_type: str) -> pyarrow.DataType:
    """The Arrow type for a primitive Delta type name."""
    if delta_type in _PRIMITIVE_TYPES:
        return _PRIMITIVE_TYPES[delta_type]
    decimal = _DECIMAL_PATTERN.fullmatch(delta_type)
    if decimal:
        return pyarrow.decimal128(int(decimal[1]), int(decimal[2]))
    raise ValueError(
        f"Partition column type {delta_type!r} is not supported for files "
        f"that do not hold the partition column."
    )
