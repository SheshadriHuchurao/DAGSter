"""Unit tests for the Sam's Club asset."""

import pathlib
from unittest import mock

import pandas as pd
import pytest

from sharkninja.retailer_pos_returns.assets import _common, sams_club
from tests.unit.retailer_pos_returns.assets import _helpers

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_sams_club_snowflake_copies_rows_from_sheet(
    tmp_path: pathlib.Path,
) -> None:
    """The asset copies Sheet1 rows with the source filename."""
    partition_key = "sams_club_returns.xlsx"
    file_path = tmp_path / partition_key

    data = {
        "Item Description [ Item Own Items ]": [
            "Widget (helper)",
            "Gadget B&M",
        ],
        "Units": [5, 10],
        "Cost %": [25.5, 50.75],
        "UPC": ["0123", "4567"],
    }

    with pd.ExcelWriter(file_path) as writer:
        df = pd.DataFrame(data)
        df.to_excel(writer, sheet_name="1", startrow=10, index=False)
        df.to_excel(writer, sheet_name="Ignored", index=False)

    with _helpers.AssetTestSetup(partition_key, file_path, _common) as setup:
        result = sams_club.sams_club_snowflake(
            setup.mocks.context,
            setup.resources.sftp,
            setup.resources.s3,
            setup.resources.snowflake,
        )

    assert result is None
    setup.mocks.download.assert_called_once_with(
        setup.mocks.context,
        setup.resources.sftp,
        sams_club.config.sftp_dir,
        _common.DOWNLOAD_DIR / "sams_club",
    )
    setup.mocks.copy.assert_called_once_with(
        setup.mocks.context,
        setup.resources.s3,
        setup.resources.snowflake,
        "sams_club",
        mock.ANY,
    )
    data_frame = setup.mocks.copy.call_args.args[4]
    assert list(data_frame.columns) == [
        "item_description",
        "units",
        "cost_percent",
        "upc",
    ]
    assert len(data_frame) == 2
    assert data_frame.index.tolist() == [12, 13]
    assert data_frame.iloc[0]["item_description"] == "Widget (helper)"
    assert data_frame.iloc[0]["units"] == 5
    assert data_frame.iloc[0]["cost_percent"] == 25.5
    assert data_frame.iloc[0]["upc"] == "0123"
    assert data_frame.iloc[1]["item_description"] == "Gadget B&M"
    assert data_frame.iloc[1]["units"] == 10
    assert data_frame.iloc[1]["cost_percent"] == 50.75
    assert data_frame.iloc[1]["upc"] == "4567"


@pytest.mark.parametrize(
    ("original_name", "expected_name"),
    [
        ("Item Description [ Item Own Items ]", "item_description"),
        ("Units (helper)", "units"),
        ("Cost B&M", "cost_brick_and_mortar"),
        ("Quantity + Units", "quantity_plus_units"),
        ("Stock %", "stock_percent"),
        ("  Spaced Column  ", "spaced_column"),
        (
            "Complex [ Item Own Items ] (helper) B&M + % Name ",
            "complex_brick_and_mortar_plus_percent_name",
        ),
    ],
)
def test_change_name_transforms_column_names(
    original_name: str, expected_name: str
) -> None:
    """The function normalizes each source header."""
    assert sams_club._change_name(original_name) == expected_name
