"""Unit tests for the Target asset."""

import csv
import pathlib
from unittest import mock

import pandas as pd

import dagster
from sharkninja.retailer_pos_returns.assets import _common, target


def test_target_snowflake_normalizes_and_filters_csv(
    tmp_path: pathlib.Path,
) -> None:
    """The asset copies normalized rows with their source row numbers."""
    file_path = tmp_path / "returns.csv"
    with file_path.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(
            [
                [
                    "DATE",
                    "MFG STYLE",
                    "BARCODE (UPC)",
                    "DPCI",
                    "ITEM DESCRIPTION",
                    "RETURN U - GUEST RETURNS",
                    "RETURN $ - GUEST RETURNS",
                    "SALES U",
                    "SALES $",
                    "EXTRA",
                ],
                [
                    "01-15-2026",
                    "style-a",
                    "0123",
                    "0456",
                    "Item A",
                    "-1,200",
                    "($1,234)",
                    "3",
                    "$2,345",
                    "kept",
                ],
                [
                    "01-16-2026",
                    "",
                    "124",
                    "457",
                    "Dropped",
                    "",
                    "",
                    "4",
                    "$50",
                    "ignored",
                ],
                [
                    "01-17-2026",
                    "",
                    "1256",
                    "4589",
                    "Item B",
                    "-7",
                    "($10)",
                    "5",
                    "$60",
                    "also kept",
                ],
            ]
        )
    sftp_resource = mock.Mock()
    s3_resource = mock.Mock()
    snowflake_resource = mock.Mock()

    with (
        dagster.build_asset_context(partition_key=file_path.name) as context,
        mock.patch.object(
            _common, "download_file", return_value=file_path
        ) as download_mock,
        mock.patch.object(
            _common, "copy_data_frame_to_snowflake"
        ) as copy_mock,
    ):
        result = target.target_snowflake(
            context, sftp_resource, s3_resource, snowflake_resource
        )

    assert result is None
    download_mock.assert_called_once_with(
        context,
        sftp_resource,
        target.config.sftp_dir,
        _common.DOWNLOAD_DIR / "target_data",
    )
    copy_mock.assert_called_once()
    assert copy_mock.call_args.args[:4] == (
        context,
        s3_resource,
        snowflake_resource,
        "target_data",
    )
    expected = pd.DataFrame(
        {
            "date": pd.to_datetime(["2026-01-15", "2026-01-17"]),
            "manufacturing_style": ["style-a", float("nan")],
            "barcode_upc": ["0123", "1256"],
            "dpci": ["0456", "4589"],
            "item_description": ["Item A", "Item B"],
            "return_units_guest_returns": ["-1200", "-7"],
            "return_dollars_guest_returns": ["-1234", "-10"],
            "sales_units": [3, 5],
            "sales_dollars": ["2345", "60"],
            "EXTRA": ["kept", "also kept"],
        },
        index=[2, 4],
    )
    pd.testing.assert_frame_equal(copy_mock.call_args.args[4], expected)
