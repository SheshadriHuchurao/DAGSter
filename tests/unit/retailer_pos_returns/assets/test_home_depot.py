"""Unit tests for the Home Depot asset."""

import pathlib

from sharkninja.retailer_pos_returns.assets import _common, home_depot
from tests.unit.retailer_pos_returns.assets import _helpers

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_home_depot_snowflake_filters_and_normalizes_sheet_data(
    tmp_path: pathlib.Path,
) -> None:
    """Only valid rows reach Snowflake with normalized names and source row numbers."""
    partition_key = "returns.xlsx"
    file_path = _helpers.create_excel_file(
        tmp_path,
        partition_key,
        {
            "Sheet1": {
                "Row Labels": ["Product A", "Product B", "Grand Total"],
                "RTV Units": [5, None, 10],
                "RTV Cost $": [50.0, 60.0, 70.0],
                "RTV Cost $ LY": [40.0, 50.0, 60.0],
                "RTV Rate %": [0.32, 0.25, 0.27],
                "RTV Rate % LY": [0.39, 0.16, 0.02],
            }
        },
    )

    with _helpers.AssetTestSetup(partition_key, file_path, _common) as setup:
        home_depot.home_depot_snowflake(
            setup.mocks.context,
            setup.resources.sftp,
            setup.resources.s3,
            setup.resources.snowflake,
        )

    setup.mocks.download.assert_called_once_with(
        setup.mocks.context,
        setup.resources.sftp,
        home_depot.config.sftp_dir,
        _common.DOWNLOAD_DIR / "home_depot",
    )
    setup.mocks.copy.assert_called_once()
    assert setup.mocks.copy.call_args.args[:4] == (
        setup.mocks.context,
        setup.resources.s3,
        setup.resources.snowflake,
        "home_depot",
    )
    data_frame = setup.mocks.copy.call_args.args[4]
    assert data_frame.index.tolist() == [2]
    assert data_frame.to_dict(orient="records") == [
        {
            "row_labels": "Product A",
            "rtv_units": 5.0,
            "rtv_cost": 50.0,
            "rtv_cost_ly": 40.0,
            "rtv_rate": 0.32,
            "rtv_rate_ly": 0.39,
        }
    ]
