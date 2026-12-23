"""Tests for EMEA distributor sell through DOMO pipeline."""

from typing import Sequence, cast
from unittest import mock

import pytest

import dagster
from sharkninja.domo import _constants, definitions
from sharkninja.domo.assets import domo_assets


def test_emea_distributor_sell_through_sql_schema() -> None:
    """Tests the SQL table creation schema for EMEA distributor sell through."""
    sql_schema = domo_assets.CREATE_EMEA_DISTRIBUTOR_SELL_THROUGH_TABLE

    expected_columns = [
        "Retailer Code",
        "Customer",
        "SKU",
        "Start",
        "SOH",
        "Sell Through Qty",
        "LY Date",
    ]

    for column in expected_columns:
        assert column in sql_schema, f"Column {column} not found in SQL schema"

    assert "CREATE OR REPLACE TABLE" in sql_schema
    assert "{table_name}" in sql_schema


def test_emea_distributor_sell_through_asset_exists() -> None:
    """Tests that the distributor sell through asset is properly defined."""
    all_assets = cast(
        Sequence[dagster.AssetsDefinition], definitions.defs.assets or []
    )
    asset_names = [asset.key.to_user_string() for asset in all_assets]

    assert "get_emea_distributor_sell_through_domo" in asset_names


def test_emea_distributor_sell_through_asset_has_correct_tags() -> None:
    """Tests that the distributor sell through asset has correct tags."""
    all_assets = cast(
        Sequence[dagster.AssetsDefinition], definitions.defs.assets or []
    )
    distributor_asset = next(
        asset
        for asset in all_assets
        if asset.key.to_user_string()
        == "get_emea_distributor_sell_through_domo"
    )

    asset_key = dagster.AssetKey(["get_emea_distributor_sell_through_domo"])
    assert distributor_asset.tags_by_key.get(asset_key) == {
        "jsm_alert_level": "normal"
    }


def test_emea_distributor_sell_through_job_exists() -> None:
    """Tests that the distributor sell through job is properly defined."""
    all_jobs = definitions.defs.jobs or []
    job_names = [job.name for job in all_jobs]

    assert "domo_emea_distributor_sell_through_job" in job_names


def test_emea_distributor_sell_through_schedule_exists() -> None:
    """Tests that the distributor sell through schedule is properly defined."""
    all_schedules = definitions.defs.schedules or []
    schedule_names = [schedule.name for schedule in all_schedules]

    assert "domo_emea_distributor_sell_through_daily" in schedule_names


@mock.patch(
    "sharkninja.domo.assets.domo_assets.sync_domo_dataset_to_snowflake"
)
@mock.patch("sharkninja.domo.assets._common.get_data_domo")
def test_emea_distributor_sell_through_asset_functionality(
    mock_get_data_domo: mock.Mock, mock_sync_domo: mock.Mock
) -> None:
    """Tests the distributor sell through asset data processing functionality."""
    s3_resource = mock.Mock()

    with dagster.build_asset_context() as context:
        result = domo_assets.get_emea_distributor_sell_through_domo(
            context, s3_resource
        )

        mock_get_data_domo.assert_called_once_with(
            s3_resource, _constants.EMEA_DISTRIBUTOR_SELL_THROUGH_DATASET_ID
        )

        mock_sync_domo.assert_called_once_with(
            domo_assets.EMEA_DISTRIBUTOR_SELL_THROUGH_CONFIG,
            s3_resource,
            context,
        )

        assert result is None


@mock.patch(
    "sharkninja.domo.assets.domo_assets.sync_domo_dataset_to_snowflake"
)
@mock.patch("sharkninja.domo.assets._common.get_data_domo")
def test_emea_distributor_sell_through_asset_error_handling(
    mock_get_data_domo: mock.Mock, mock_sync_domo: mock.Mock
) -> None:
    """Tests that the distributor sell through asset handles errors properly."""
    mock_get_data_domo.side_effect = Exception("DOMO API Error")

    s3_resource = mock.Mock()

    with dagster.build_asset_context() as context:
        with pytest.raises(Exception, match="DOMO API Error"):
            domo_assets.get_emea_distributor_sell_through_domo(
                context, s3_resource
            )
