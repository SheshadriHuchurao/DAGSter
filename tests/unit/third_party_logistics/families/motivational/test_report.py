"""In this module are tests for reading a Motivational report."""

import pathlib
from unittest import mock

import pandas as pd

from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    report,
)


def test_the_inventory_header_is_renamed_off_a_reserved_word() -> None:
    """`Group` becomes `sku_group`; `group` is reserved in Snowflake."""
    config = motivational_constants.INVENTORY_CONFIG
    delivered = pd.DataFrame(
        [["1000CH3000", "Parts", "a", "1", "2", "3", "4", "5", "6"]],
        columns=[
            "SKU #",
            "Group",
            "SKU Desc",
            "WMS System AV",
            "WMS System OH",
            "WMS System DM",
            "WMS System AH",
            "Committed",
            "Total",
        ],
    )

    with mock.patch.object(report.pd, "read_csv", return_value=delivered):
        frame = report.read_report(
            mock.Mock(),
            pathlib.Path("142-ClientInventory-20260909.csv"),
            config,
        )

    assert "sku_group" in frame.columns
    assert "group" not in frame.columns
    assert set(config.columns) <= set(frame.columns)


def test_a_header_only_file_reads_as_an_empty_frame(
    tmp_path: pathlib.Path,
) -> None:
    """A day with nothing counted is an empty load, not an error."""
    file_path = tmp_path / "735_cycle_counts_20260909_1109.csv"
    file_path.write_text(
        ",".join(motivational_constants.CYCLECOUNT_CONFIG.columns) + "\n"
    )

    frame = report.read_report(
        mock.Mock(), file_path, motivational_constants.CYCLECOUNT_CONFIG
    )

    assert frame.empty
    assert list(frame.columns) == list(
        motivational_constants.CYCLECOUNT_CONFIG.columns
    )
