"""In this module are tests for the Metro report configs."""

import pathlib
import re
from typing import Final

import pytest

from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)

_SQL_DIR: Final = pathlib.Path(metro_constants.__file__).parents[2] / "sql"


@pytest.mark.parametrize("config", metro_constants.CONFIGS)
def test_the_declared_columns_match_the_ddl(
    config: metro_constants.MetroReportConfig,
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
    assert f"CREATE TABLE IF NOT EXISTS {config.identifier} (" in ddl


@pytest.mark.parametrize("config", metro_constants.CONFIGS)
def test_every_column_is_declared_once(
    config: metro_constants.MetroReportConfig,
) -> None:
    """Two headers normalizing alike would load into one column."""
    assert len(set(config.columns)) == len(config.columns)


def test_every_inventory_shape_is_within_the_columns() -> None:
    """Tests each header shape only uses declared columns."""
    config = metro_constants.INVENTORY_CONFIG
    for shape in config.header.shapes:
        assert set(shape) <= set(config.columns)
    assert set().union(*config.header.shapes) == set(config.columns)


def test_a_delivery_of_neither_shape_is_checked_against_every_column() -> None:
    """Tests `shape_of` falls back to the full column list."""
    config = metro_constants.INVENTORY_CONFIG

    assert config.shape_of(["code", "surprise"]) == config.columns
    assert config.shape_of(list(config.header.shapes[1])) == (
        config.header.shapes[1]
    )


@pytest.mark.parametrize(
    ("config", "file_name", "matches"),
    [
        (
            metro_constants.D2C_CYCLECOUNT_CONFIG,
            "CYCLE COUNT D2C- 01-30-2025  JANUARY  COUNTS  #44.csv",
            True,
        ),
        (
            metro_constants.RTL_CYCLECOUNT_CONFIG,
            "CYCLE COUNT METRO AND HYMUS (RETAIL)- 06-12-2026  B#5.csv",
            True,
        ),
        # Misfiled in the retail archive.
        (
            metro_constants.RTL_CYCLECOUNT_CONFIG,
            "CYCLE COUNT D2C- 06-30-2021.csv",
            False,
        ),
        (
            metro_constants.INVENTORY_CONFIG,
            "Metro_SharkNinja_Inventory_2026-07-01.csv",
            True,
        ),
        (
            metro_constants.INVENTORY_CONFIG,
            "SNJE_Inventory_20240911.csv",
            False,
        ),
        (
            metro_constants.INVENTORY_CONFIG,
            "New_Metro_SharkNinja_Inventory_2025-02-10.csv",
            False,
        ),
    ],
)
def test_the_name_patterns_keep_the_deprecated_pipelines(
    config: metro_constants.MetroReportConfig, file_name: str, matches: bool
) -> None:
    """Tests which delivered names each report accepts."""
    assert bool(re.match(config.name_pattern, file_name)) is matches


def test_the_backstops_avoid_the_taken_hours() -> None:
    """13:00 to 16:30 UTC is taken by the other 3PL backstops."""
    for cron in (
        metro_constants.D2C_CYCLECOUNT_SCHEDULE_CRON,
        metro_constants.RTL_CYCLECOUNT_SCHEDULE_CRON,
        metro_constants.INVENTORY_SCHEDULE_CRON,
    ):
        assert not 13 <= int(cron.split()[1]) <= 16


@pytest.mark.parametrize("config", metro_constants.CONFIGS)
def test_every_date_pattern_names_a_year_month_and_day(
    config: metro_constants.MetroReportConfig,
) -> None:
    """Tests `delivery_date` can read each pattern's groups by name."""
    assert set(re.compile(config.date_pattern).groupindex) == {
        "year",
        "month",
        "day",
    }


def test_d2c_reads_only_its_own_archive() -> None:
    """The D2C files misfiled in the retail archive predate the partitions."""
    assert metro_constants.D2C_CYCLECOUNT_CONFIG.archive_directory.endswith(
        "/D2C/CycleCount"
    )
