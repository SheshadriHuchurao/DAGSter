"""In this module are tests for the Universal report configs."""

import datetime
import pathlib
import re
from typing import Final

import pytest

from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)

_INVENTORY: Final = universal_constants.INVENTORY_CONFIG
_CYCLECOUNT: Final = universal_constants.CYCLECOUNT_CONFIG
_SQL_DIR: Final = pathlib.Path(universal_constants.__file__).parents[2] / "sql"


@pytest.mark.parametrize(
    ("config", "file_name", "expected"),
    [
        (_INVENTORY, "EPAutoReport_20260928030005.csv", "2026-09-28"),
        (
            _CYCLECOUNT,
            "SN Cycle counts 09.25.2026-09.28.2026-16-56.csv",
            "2026-09-28",
        ),
    ],
)
def test_the_delivery_date_comes_from_the_file_name(
    config: universal_constants.UniversalReportConfig,
    file_name: str,
    expected: str,
) -> None:
    """Cycle count takes the second date, as the deprecated pipeline does."""
    assert config.delivery_date(file_name) == datetime.date.fromisoformat(
        expected
    )


@pytest.mark.parametrize(
    ("config", "file_name"),
    [
        (_INVENTORY, "EPAutoReport_20260931030005.csv"),
        (_CYCLECOUNT, "Carrier Misses 8.18.2026.xls"),
        (_CYCLECOUNT, "SN Cycle counts 05.13.2021-05.20.2021.csv"),
    ],
)
def test_a_malformed_name_has_no_date(
    config: universal_constants.UniversalReportConfig, file_name: str
) -> None:
    """Tests a name without a valid date yields `None`."""
    assert config.delivery_date(file_name) is None


def test_the_cycle_count_glob_excludes_the_stray_workbook() -> None:
    """`Carrier Misses 8.18.2026.xls` sits in the cycle count inbox."""
    assert not pathlib.PurePath("Carrier Misses 8.18.2026.xls").match(
        _CYCLECOUNT.glob
    )
    assert pathlib.PurePath(
        "SN Cycle counts 09.28.2026-09.28.2026-16-56.csv"
    ).match(_CYCLECOUNT.glob)


@pytest.mark.parametrize("config", universal_constants.CONFIGS)
def test_every_rename_targets_a_declared_column(
    config: universal_constants.UniversalReportConfig,
) -> None:
    """Tests renames land on declared names."""
    assert set(config.header_renames.values()) <= set(config.columns)


@pytest.mark.parametrize("config", universal_constants.CONFIGS)
def test_the_declared_columns_match_the_ddl(
    config: universal_constants.UniversalReportConfig,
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
