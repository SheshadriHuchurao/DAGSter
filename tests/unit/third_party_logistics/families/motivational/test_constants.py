"""In this module are tests for the Motivational report configs."""

import pathlib
import re
from typing import Final

import pytest

from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)

_CYCLECOUNT: Final = motivational_constants.CYCLECOUNT_CONFIG
_INVENTORY: Final = motivational_constants.INVENTORY_CONFIG
_SQL_DIR: Final = (
    pathlib.Path(motivational_constants.__file__).parents[2] / "sql"
)


def test_the_inventory_glob_excludes_the_pallet_report() -> None:
    """The `.txt` pallet report shares the inventory report's stem."""
    glob = _INVENTORY.glob("142")

    assert pathlib.PurePath("142-ClientInventory-20260909.csv").match(glob)
    assert not pathlib.PurePath("142-ClientInventory-20260909.txt").match(glob)


@pytest.mark.parametrize(
    ("config", "rejected"),
    [
        (_CYCLECOUNT, "Bad_142_cycle_counts_20231110_1111.csv"),
        (_CYCLECOUNT, "BAD_142_cycle_counts_20231110_1111.csv"),
        (_INVENTORY, "Bad_142-ClientInventory-20260909.csv"),
    ],
)
def test_the_globs_exclude_the_warehouse_rejected_files(
    config: motivational_constants.MotivationalReportConfig, rejected: str
) -> None:
    """Tests that a `Bad_` file is never matched."""
    assert not pathlib.PurePath(rejected).match(config.glob("142"))


def test_a_merchants_glob_excludes_another_merchants_file() -> None:
    """Tests that one merchant's glob does not match another's file."""
    assert not pathlib.PurePath("2502_cycle_counts_20260909_1109.csv").match(
        _CYCLECOUNT.glob("142")
    )


def test_every_date_pattern_captures_a_year_month_and_day() -> None:
    """Tests each date pattern has exactly three groups."""
    for config in motivational_constants.CONFIGS:
        assert re.compile(config.date_pattern).groups == 3, config.identifier


def test_the_merchants_match_the_deprecated_pipeline() -> None:
    """The migrated tables must hold what the deprecated ones hold."""
    assert _CYCLECOUNT.merchants.accepted == ("735", "2502")
    assert _CYCLECOUNT.merchants.excluded == ("142",)
    assert _INVENTORY.merchants.accepted == ("142", "2502")


def test_the_column_the_old_table_drops_stays_undeclared() -> None:
    """`WMS System AH` is left out, as the deprecated table leaves it out."""
    assert "wms_system_ah" not in _INVENTORY.columns


@pytest.mark.parametrize("config", motivational_constants.CONFIGS)
def test_the_declared_columns_match_the_ddl(
    config: motivational_constants.MotivationalReportConfig,
) -> None:
    """Tests the config and the DDL declare the same columns."""
    ddl = (_SQL_DIR / f"create_table_{config.identifier}.sql").read_text()
    body = ddl[ddl.index("(") : ddl.rindex(")")]
    declared = [
        match.group(1)
        for match in re.finditer(r"^\s{4}(\w+) ", body, re.MULTILINE)
    ]

    assert declared == [*config.columns, "_loaded_at", "_file_name"]
    assert "_loaded_at TIMESTAMP_TZ NOT NULL" in ddl
