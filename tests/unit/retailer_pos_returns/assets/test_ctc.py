"""Unit tests for the CTC asset."""

import pathlib
from unittest import mock

import pandas as pd

import dagster
from sharkninja.retailer_pos_returns.assets import _common, ctc


def test_ctc_snowflake_renames_columns_and_copies(
    tmp_path: pathlib.Path,
) -> None:
    """The asset normalizes Excel column names before it copies data to Snowflake."""
    partition_key = "ctc_returns.xlsx"
    file_path = tmp_path / partition_key
    with pd.ExcelWriter(file_path) as writer:
        pd.DataFrame({"ignored": ["not return data"]}).to_excel(
            writer, sheet_name="Report_1", index=False
        )
        pd.DataFrame(
            {
                "Week": ["Week 1 2026", "Week 2 2026"],
                "Fob #": ["1271", "GBNY"],
                "Product #": ["012345", "567890"],
                "ASP": [308.82, 139.93],
            }
        ).to_excel(writer, sheet_name="Report_2", index=False, startrow=2)
    sftp_resource = mock.Mock()
    s3_resource = mock.Mock()
    snowflake_resource = mock.Mock()

    with (
        dagster.build_asset_context(partition_key=partition_key) as context,
        mock.patch.object(
            _common, "download_file", return_value=file_path
        ) as download_mock,
        mock.patch.object(
            _common, "copy_data_frame_to_snowflake"
        ) as copy_mock,
        mock.patch.object(ctc, "_DOWNLOAD_DIR", tmp_path),
    ):
        result = ctc.ctc_snowflake(
            context, sftp_resource, s3_resource, snowflake_resource
        )

    assert result is None
    download_mock.assert_called_once_with(
        context,
        sftp_resource,
        ctc.config.sftp_dir,
        tmp_path,
    )
    copy_mock.assert_called_once()
    assert copy_mock.call_args.args[:4] == (
        context,
        s3_resource,
        snowflake_resource,
        "ctc",
    )
    actual_dataframe = copy_mock.call_args.args[4]
    expected = pd.DataFrame(
        {
            "week": ["Week 1 2026", "Week 2 2026"],
            "fob_number": ["1271", "GBNY"],
            "product_number": ["012345", "567890"],
            "asp": [308.82, 139.93],
        },
        index=[4, 5],
        dtype=object,
    )
    pd.testing.assert_frame_equal(actual_dataframe, expected)
