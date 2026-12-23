"""In this module are jobs for downloading files from domo and uploading them to S3."""

# pylint: disable=assignment-from-no-return

from dagster import AssetSelection, define_asset_job

domo_the_hub_dataset_job = define_asset_job(
    name="domo_the_hub_dataset_job",
    selection=AssetSelection.assets(
        "get_hub_circana_data_domo", "dbt_ssna_domo_refresh_trigger"
    ),
)

domo_emea_pos_formatted_job = define_asset_job(
    name="domo_emea_pos_formatted_job",
    selection=AssetSelection.assets("get_emea_pos_formatted_domo"),
)

domo_emea_distributor_sell_through_job = define_asset_job(
    name="domo_emea_distributor_sell_through_job",
    selection=AssetSelection.assets("get_emea_distributor_sell_through_domo"),
)

domo_us_weekly_store_pos_job = define_asset_job(
    name="domo_us_weekly_store_pos_job",
    selection=AssetSelection.assets("get_us_weekly_store_pos_domo"),
)

domo_fedex_invoices_job = define_asset_job(
    name="domo_fedex_invoices_job",
    selection=AssetSelection.assets("get_fedex_invoices_domo"),
)

domo_black_friday_daily_pos_job = define_asset_job(
    name="domo_black_friday_daily_pos_job",
    selection=AssetSelection.assets("get_black_friday_daily_pos_domo"),
)

domo_narvar_historical_shipment_job = define_asset_job(
    name="domo_narvar_historical_shipment_job",
    selection=AssetSelection.assets("get_narvar_historical_shipment"),
)

domo_shipping_label_job = define_asset_job(
    name="domo_shipping_label_job",
    selection=AssetSelection.assets("get_shipping_label_domo"),
)

domo_carrier_pickup_job = define_asset_job(
    name="domo_carrier_pickup_job",
    selection=AssetSelection.assets("get_carrier_pickup_domo"),
)
