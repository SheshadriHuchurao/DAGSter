"""Unit tests for the Walmart Canada asset."""

import pathlib
from unittest import mock

import pandas as pd
import pytest

from sharkninja.retailer_pos_returns.assets import _common, walmart_canada
from tests.unit.retailer_pos_returns.assets import _helpers

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_walmart_canada_snowflake_copies_rows(
    tmp_path: pathlib.Path,
) -> None:
    """The asset copies rows with the source filename and Excel row numbers."""
    partition_key = "returns.xlsx"
    file_path = tmp_path / partition_key

    data = {
        "WM Week": [202636, 202636],
        "Vendor Stk Nbr": ["AF100C", "AF100CNV"],
        "POS Qty": [377, 55],
    }

    with pd.ExcelWriter(file_path) as writer:
        df = pd.DataFrame(data)
        df.to_excel(writer, sheet_name="Sheet1", index=False)

    with _helpers.AssetTestSetup(partition_key, file_path, _common) as setup:
        result = walmart_canada.walmart_canada_snowflake(
            setup.mocks.context,
            setup.resources.sftp,
            setup.resources.s3,
            setup.resources.snowflake,
        )

    assert result is None
    setup.mocks.download.assert_called_once_with(
        setup.mocks.context,
        setup.resources.sftp,
        walmart_canada.config.sftp_dir,
        _common.DOWNLOAD_DIR / "walmart_canada",
    )
    setup.mocks.copy.assert_called_once_with(
        setup.mocks.context,
        setup.resources.s3,
        setup.resources.snowflake,
        "walmart_canada",
        mock.ANY,
    )
    data_frame = setup.mocks.copy.call_args.args[4]
    assert list(data_frame.columns) == [
        "wm_week",
        "vendor_stk_nbr",
        "pos_qty",
    ]
    assert len(data_frame) == 2
    assert data_frame.index.tolist() == [2, 3]
    assert data_frame.iloc[0]["wm_week"] == 202636
    assert data_frame.iloc[0]["vendor_stk_nbr"] == "AF100C"
    assert data_frame.iloc[0]["pos_qty"] == 377
    assert data_frame.iloc[1]["wm_week"] == 202636
    assert data_frame.iloc[1]["vendor_stk_nbr"] == "AF100CNV"
    assert data_frame.iloc[1]["pos_qty"] == 55


@pytest.mark.parametrize(
    ("original_name", "expected_name"),
    [
        ("Item Name", "item_name"),
        ("Quantity Returned", "quantity_returned"),
        ("Return Reason", "return_reason"),
        ("Product SKU", "product_sku"),
        ("Store Number", "store_number"),
        ("  Spaced Column  ", "spaced_column"),
    ],
)
def test_change_name_transforms_column_names(
    original_name: str, expected_name: str
) -> None:
    """The function normalizes each source header."""
    assert walmart_canada._change_name(original_name) == expected_name
