"""Module defining the job for New Horizons Reverse ETL."""

# pylint: disable=assignment-from-no-return

from dagster import AssetSelection, define_asset_job

new_horizons_reverse_etl_selection = AssetSelection.assets(
    "new_horizons_reverse_etl"
)

new_horizons_reverse_etl_job = define_asset_job(
    name="new_horizons_reverse_etl_job",
    selection=new_horizons_reverse_etl_selection,
)
