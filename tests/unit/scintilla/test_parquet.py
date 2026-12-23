"""Unit tests for sharkninja.scintilla._parquet, with real small Parquet files."""

import datetime
import decimal
import pathlib
from typing import Any

import pyarrow
import pyarrow.parquet
import pytest

from sharkninja.scintilla import _parquet


def _write(path: pathlib.Path, columns: dict[str, Any]) -> pathlib.Path:
    """A Parquet file with the given columns."""
    pyarrow.parquet.write_table(pyarrow.table(columns), path)
    return path


def _read(path: pathlib.Path) -> pyarrow.Table:
    """The table in a Parquet file."""
    return pyarrow.parquet.read_table(path)


class TestPartitionColumns:
    """Partition values that live only in the file list."""

    def test_missing_partition_column_is_added_with_its_type(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A date partition value becomes a date column on every row."""
        source = _write(tmp_path / "in.parquet", {"cal_dt": [1, 2, 3]})
        result = _parquet.prepare(
            source,
            tmp_path / "out.parquet",
            {"geo_region_cd": "US", "bus_dt": "2026-10-12"},
            {"geo_region_cd": "string", "bus_dt": "date"},
        )
        table = _read(tmp_path / "out.parquet")
        assert result == _parquet.PreparedFile(rows=3, change_rows_dropped=0)
        assert table["geo_region_cd"].to_pylist() == ["US"] * 3
        assert table["bus_dt"].type == pyarrow.date32()
        assert table["bus_dt"].to_pylist() == [datetime.date(2026, 10, 12)] * 3

    def test_column_already_in_the_file_is_kept(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The file's own values win over the file list."""
        source = _write(tmp_path / "in.parquet", {"geo_region_cd": ["CA"]})
        _parquet.prepare(
            source,
            tmp_path / "out.parquet",
            {"geo_region_cd": "US"},
            {"geo_region_cd": "string"},
        )
        table = _read(tmp_path / "out.parquet")
        assert table["geo_region_cd"].to_pylist() == ["CA"]
        assert table.num_columns == 1

    @pytest.mark.parametrize(
        ("delta_type", "raw", "expected"),
        [
            ("long", "7", 7),
            ("integer", "7", 7),
            ("boolean", "true", True),
            ("decimal(18,2)", "1.50", decimal.Decimal("1.50")),
            ("string", None, None),
        ],
    )
    def test_value_types(
        self,
        tmp_path: pathlib.Path,
        delta_type: str,
        raw: Any,
        expected: Any,
    ) -> None:
        """Each supported Delta type is cast from its string value."""
        source = _write(tmp_path / "in.parquet", {"x": [0]})
        _parquet.prepare(
            source, tmp_path / "out.parquet", {"p": raw}, {"p": delta_type}
        )
        assert _read(tmp_path / "out.parquet")["p"].to_pylist() == [expected]

    def test_unsupported_type_raises(self, tmp_path: pathlib.Path) -> None:
        """A complex type cannot come from a single string."""
        source = _write(tmp_path / "in.parquet", {"x": [0]})
        with pytest.raises(ValueError, match="not supported"):
            _parquet.prepare(
                source,
                tmp_path / "out.parquet",
                {"p": "x"},
                {"p": "array<string>"},
            )


class TestChangeRows:
    """Change data feed rows and columns."""

    def test_change_rows_and_columns_are_removed(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Only current-state rows remain, without the CDC columns."""
        source = _write(
            tmp_path / "in.parquet",
            {
                "id": [1, 2, 3, 4],
                "_change_type": [None, "update_preimage", None, None],
                "__is_cdc": [False, True, None, True],
            },
        )
        result = _parquet.prepare(source, tmp_path / "out.parquet", {}, {})
        table = _read(tmp_path / "out.parquet")
        assert result == _parquet.PreparedFile(rows=2, change_rows_dropped=2)
        assert table.column_names == ["id"]
        assert table["id"].to_pylist() == [1, 3]

    def test_file_without_change_columns_is_unchanged(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Tables without the change data feed pass through."""
        source = _write(tmp_path / "in.parquet", {"id": [1, 2]})
        result = _parquet.prepare(source, tmp_path / "out.parquet", {}, {})
        assert result == _parquet.PreparedFile(rows=2, change_rows_dropped=0)
        assert _read(tmp_path / "out.parquet")["id"].to_pylist() == [1, 2]
