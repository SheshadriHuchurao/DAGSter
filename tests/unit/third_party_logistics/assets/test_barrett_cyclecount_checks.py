"""In this module are tests for `barrett_cyclecount_checks`."""

import pathlib
import re

import pytest

import dagster
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import (
    barrett_cyclecount,
    barrett_cyclecount_checks,
)

_EXPECTED = (
    _constants.BARRETT_CYCLECOUNT_SOURCE_COLUMNS
    + _constants.BARRETT_CYCLECOUNT_LOADER_COLUMNS
)


def _csv(tmp_path: pathlib.Path, columns: tuple[str, ...]) -> pathlib.Path:
    """A CSV file carrying a header row of the given columns and one row."""
    file_path = tmp_path / "barrett-cyclecount.csv"
    header = ",".join(f'"{column}"' for column in columns)
    row = ",".join('"x"' for _ in columns)
    file_path.write_text(f"{header}\n{row}\n", encoding="utf-8")
    return file_path


def _run(file_path: pathlib.Path) -> dagster.AssetCheckResult:
    """The check's result for a CSV file."""
    result = barrett_cyclecount_checks.barrett_cyclecount_columns_are_declared(
        dagster.build_asset_check_context(), file_path
    )
    assert isinstance(result, dagster.AssetCheckResult)
    return result


def _columns(result: dagster.AssetCheckResult, key: str) -> list[str]:
    """One of the result's column lists, unwrapped from its metadata value."""
    assert result.metadata is not None
    return list(result.metadata[key].value)  # type: ignore[union-attr,arg-type]


def test_the_declared_columns_pass(tmp_path: pathlib.Path) -> None:
    """Tests that the columns the workbooks do carry raise nothing."""
    result = _run(_csv(tmp_path, _EXPECTED))

    assert result.passed
    assert not _columns(result, "undeclared_in_the_table")
    assert not _columns(result, "absent_from_the_workbooks")


def test_a_reordered_column_passes(tmp_path: pathlib.Path) -> None:
    """Tests that reordering is not reported.

    `COPY INTO` maps the CSV's header onto the table by name, so a reordered
    column cannot shift a value and there is nothing to warn about.
    """
    result = _run(_csv(tmp_path, tuple(reversed(_EXPECTED))))

    assert result.passed


def test_a_new_source_column_is_reported(tmp_path: pathlib.Path) -> None:
    """Tests that a column added to the sheet is reported, not fatal.

    This is the case the check exists for: the load drops the column and
    only logs it, so its values are discarded on every run.
    """
    result = _run(_csv(tmp_path, _EXPECTED + ("cycle_count_owner",)))

    assert not result.passed
    # WARN, so a run still materialises the table.
    assert result.severity == dagster.AssetCheckSeverity.WARN
    assert _columns(result, "undeclared_in_the_table") == ["cycle_count_owner"]
    assert not _columns(result, "absent_from_the_workbooks")


def test_a_removed_source_column_is_reported(tmp_path: pathlib.Path) -> None:
    """Tests that a declared column absent from the sheet is reported."""
    result = _run(
        _csv(tmp_path, tuple(c for c in _EXPECTED if c != "velocity"))
    )

    assert not result.passed
    assert _columns(result, "absent_from_the_workbooks") == ["velocity"]
    assert not _columns(result, "undeclared_in_the_table")


def test_a_renamed_source_column_is_reported_as_both(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a rename reads as one absent and one undeclared column."""
    renamed = tuple(
        "wms_item_code" if column == "wms_item" else column
        for column in _EXPECTED
    )

    result = _run(_csv(tmp_path, renamed))

    assert not result.passed
    assert _columns(result, "undeclared_in_the_table") == ["wms_item_code"]
    assert _columns(result, "absent_from_the_workbooks") == ["wms_item"]


def test_the_expected_columns_match_the_landing_table() -> None:
    """Tests that the constants cannot drift from the CREATE TABLE script.

    The check compares a run's CSV against constants rather than querying
    Snowflake, so those constants have to stay equal to the columns the
    landing table actually declares.
    """
    sql_path = (
        pathlib.Path(barrett_cyclecount.__file__).parent.parent
        / "sql"
        / f"create_table_{barrett_cyclecount.DATA_SET_DEF.data_set_name}.sql"
    )
    declared = re.findall(
        r"^ {4}(\w+) +(?:VARCHAR|INT|TIMESTAMP_TZ)",
        sql_path.read_text(encoding="utf-8"),
        re.MULTILINE,
    )

    # `_loaded_at` is stamped by `copy_file_into_table` in Snowflake, so it
    # is declared but never present in the CSV the check reads.
    assert declared == list(_EXPECTED) + ["_loaded_at"]


@pytest.mark.parametrize("contents", ["", "\n"])
def test_an_empty_csv_reports_every_column_absent(
    tmp_path: pathlib.Path, contents: str
) -> None:
    """Tests that a header-less CSV is reported rather than raising."""
    file_path = tmp_path / "barrett-cyclecount.csv"
    file_path.write_text(contents, encoding="utf-8")

    result = _run(file_path)

    assert not result.passed
    assert _columns(result, "absent_from_the_workbooks") == list(_EXPECTED)
