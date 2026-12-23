"""This module defines the jobs for SPS assets."""

# pylint: disable=assignment-from-no-return

from dagster import AssetSelection, define_asset_job

sps_base_asset_selection = AssetSelection.assets(
    "sps_activity_base_asset",
    "sps_item_base_asset",
    "sps_location_base_asset",
    "sps_activity_extended_asset",
    "sps_item_extended_asset",
    "sps_location_extended_asset",
)

sps_base_job = define_asset_job(
    name="sps_base_job",
    selection=sps_base_asset_selection,
    description="Job to run all SPS base and extended assets (activity, item, location)",
)
