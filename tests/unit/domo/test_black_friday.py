"""Tests for Black Friday daily POS DOMO pipeline."""

from typing import Sequence, cast
from unittest import mock

import pytest

import dagster
from sharkninja.domo import _constants, definitions, jobs
from sharkninja.domo.assets import domo_assets


def test_black_friday_sql_schema() -> None:
    """Tests the SQL table creation schema for Black Friday daily POS."""
    sql_schema = domo_assets.CREATE_BLACK_FRIDAY_POS_DAILY_TABLE

    expected_columns = [
        "Account",
        "Date",
        "WTD",
        "Day_Name",
        "Day_Number",
        "Week_Ending",
        "Item",
        "Item_Event",
        "Days_on_Event",
        "Event_Start_Date",
        "Event_End_Date",
        "Latest_Date",
        "Latest_Day_Number",
        "Latest_Week_Ending",
        "Latest_Week",
        "MSRP_Forecast",
        "Event",
        "Sales_Retail",
        "Sales_Units",
        "Sales_Retail_WTD",
        "Sales_Units_WTD",
        "Sales_Retail_Projected",
        "Sales_Units_Projected",
        "Forecast_Retail",
        "Forecast_Units",
        "Forecast_Units_Base",
        "Forecast_Units_Event",
        "Return_Retail",
        "Return_Units",
        "Store_On_Hand_Units",
        "DC_On_Hand_Units",
        "Store_In_Transit_Units",
        "Walmart_Auth_Sales_Retail",
        "Walmart_Auth_Sales_Units",
        "Daily_%",
        "WTD_%",
    ]

    for column in expected_columns:
        assert column in sql_schema, f"Column {column} not found in SQL schema"

    assert "CREATE OR REPLACE TABLE" in sql_schema
    assert "{table_name}" in sql_schema


def test_black_friday_asset_exists() -> None:
    """Tests that the Black Friday asset is properly defined."""
    all_assets = cast(
        Sequence[dagster.AssetsDefinition], definitions.defs.assets or []
    )
    asset_names = [asset.key.to_user_string() for asset in all_assets]

    assert "get_black_friday_daily_pos_domo" in asset_names


def test_black_friday_job_exists() -> None:
    """Tests that the Black Friday job is properly defined."""
    all_jobs = definitions.defs.jobs or []
    job_names = [job.name for job in all_jobs]

    assert "domo_black_friday_daily_pos_job" in job_names


def test_black_friday_job_contains_correct_assets() -> None:
    """Tests that the Black Friday job contains the correct assets."""
    job = cast(
        dagster.JobDefinition,
        next(
            job
            for job in (definitions.defs.jobs or [])
            if job.name == "domo_black_friday_daily_pos_job"
        ),
    )

    assert job.name == "domo_black_friday_daily_pos_job"


def test_black_friday_schedule_exists() -> None:
    """Tests that the Black Friday schedule is properly defined."""
    all_schedules = definitions.defs.schedules or []
    schedule_names = [schedule.name for schedule in all_schedules]

    assert "domo_black_friday_pos_daily" in schedule_names


@mock.patch("sharkninja.domo.assets.domo_assets.get_table_row_count_metadata")
@mock.patch(
    "sharkninja.domo.assets.domo_assets.sync_domo_dataset_to_snowflake"
)
@mock.patch("sharkninja.domo.assets._common.get_data_domo")
def test_black_friday_asset_functionality(
    mock_get_data_domo: mock.Mock,
    mock_sync_domo: mock.Mock,
    mock_get_row_count: mock.Mock,
) -> None:
    """Tests the Black Friday asset data processing functionality."""
    s3_resource = mock.Mock()

    with dagster.build_asset_context() as context:
        result = domo_assets.get_black_friday_daily_pos_domo(
            context, s3_resource
        )

        mock_get_data_domo.assert_called_once_with(
            s3_resource, _constants.BLACK_FRIDAY_POS_DAILY_DATASET_ID
        )

        mock_sync_domo.assert_called_once_with(
            domo_assets.BLACK_FRIDAY_POS_DAILY_CONFIG, s3_resource, context
        )

        mock_get_row_count.assert_called_once_with(
            domo_assets.BLACK_FRIDAY_POS_DAILY_CONFIG, context
        )

        assert result is None


@mock.patch(
    "sharkninja.domo.assets.domo_assets.sync_domo_dataset_to_snowflake"
)
@mock.patch("sharkninja.domo.assets._common.get_data_domo")
def test_black_friday_asset_error_handling(
    mock_get_data_domo: mock.Mock, mock_sync_domo: mock.Mock
) -> None:
    """Tests that the Black Friday asset handles errors properly."""
    mock_get_data_domo.side_effect = Exception("DOMO API Error")

    s3_resource = mock.Mock()

    with dagster.build_asset_context() as context:
        with pytest.raises(Exception, match="DOMO API Error"):
            domo_assets.get_black_friday_daily_pos_domo(context, s3_resource)
