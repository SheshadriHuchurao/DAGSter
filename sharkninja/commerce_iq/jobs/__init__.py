"""In this module are jobs for commerce_iq data."""

# pylint: disable=assignment-from-no-return

from dagster import AssetSelection, define_asset_job

commerce_iq_data_sync_job = define_asset_job(
    name="commerce_iq_data_sync_job",
    selection=AssetSelection.assets(
        "boomerang_commerce", "boomerang_commerce_ca"
    ),
)
