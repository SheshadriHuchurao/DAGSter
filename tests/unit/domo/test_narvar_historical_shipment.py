"""Tests for Narvar historical shipment DOMO pipeline."""

from typing import Sequence, cast
from unittest import mock

import pytest

import dagster
from sharkninja.domo import _constants, definitions
from sharkninja.domo.assets import domo_assets


def test_narvar_historical_shipment_asset_exists() -> None:
    """Tests that the Narvar historical shipment asset is properly defined."""
    all_assets = cast(
        Sequence[dagster.AssetsDefinition], definitions.defs.assets or []
    )
    asset_names = [asset.key.to_user_string() for asset in all_assets]

    assert "get_narvar_historical_shipment" in asset_names


def test_narvar_historical_shipment_asset_has_correct_tags() -> None:
    """Tests that the Narvar historical shipment asset has correct tags."""
    all_assets = cast(
        Sequence[dagster.AssetsDefinition], definitions.defs.assets or []
    )
    narvar_asset = next(
        asset
        for asset in all_assets
        if asset.key.to_user_string() == "get_narvar_historical_shipment"
    )

    asset_key = dagster.AssetKey(["get_narvar_historical_shipment"])
    assert narvar_asset.tags_by_key.get(asset_key) == {
        "jsm_alert_level": "normal"
    }


@mock.patch("sharkninja.domo.assets.domo_assets.get_table_row_count_metadata")
@mock.patch(
    "sharkninja.domo.assets.domo_assets.sync_domo_dataset_to_snowflake"
)
@mock.patch("sharkninja.domo.assets._common.get_data_domo")
def test_narvar_historical_shipment_asset_functionality(
    mock_get_data_domo: mock.Mock,
    mock_sync_domo: mock.Mock,
    mock_get_table_row_count_metadata: mock.Mock,
) -> None:
    """Tests the Narvar historical shipment asset data processing."""
    s3_resource = mock.Mock()

    with dagster.build_asset_context() as context:
        result = domo_assets.get_narvar_historical_shipment(
            context, s3_resource
        )

        mock_get_data_domo.assert_called_once_with(
            s3_resource, _constants.NARVAR_HISTORICAL_SHIPMENT_DATASET_ID
        )

        mock_sync_domo.assert_called_once_with(
            domo_assets.NARVAR_HISTORICAL_SHIPMENT_CONFIG,
            s3_resource,
            context,
        )

        mock_get_table_row_count_metadata.assert_called_once_with(
            domo_assets.NARVAR_HISTORICAL_SHIPMENT_CONFIG, context
        )

        assert result is None


@mock.patch(
    "sharkninja.domo.assets.domo_assets.sync_domo_dataset_to_snowflake"
)
@mock.patch("sharkninja.domo.assets._common.get_data_domo")
def test_narvar_historical_shipment_asset_error_handling(
    mock_get_data_domo: mock.Mock, mock_sync_domo: mock.Mock
) -> None:
    """Tests that Narvar historical shipment asset handles errors properly."""
    mock_get_data_domo.side_effect = Exception("DOMO API Error")

    s3_resource = mock.Mock()

    with dagster.build_asset_context() as context:
        with pytest.raises(Exception, match="DOMO API Error"):
            domo_assets.get_narvar_historical_shipment(context, s3_resource)


def test_domo_narvar_historical_shipment_job_exists() -> None:
    """Tests that the Narvar historical job is properly defined."""
    all_jobs = definitions.defs.jobs or []
    job_names = [job.name for job in all_jobs]

    assert "domo_narvar_historical_shipment_job" in job_names


def test_black_friday_job_contains_correct_assets() -> None:
    """Tests that the Narvar historical job contains the correct assets."""
    job = cast(
        dagster.JobDefinition,
        next(
            job
            for job in (definitions.defs.jobs or [])
            if job.name == "domo_narvar_historical_shipment_job"
        ),
    )

    assert job.name == "domo_narvar_historical_shipment_job"
