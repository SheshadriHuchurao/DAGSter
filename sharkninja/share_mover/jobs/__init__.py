"""In this module are jobs for external share mover,
which moves data from external sources to the data lake."""

# pylint: disable=assignment-from-no-return

from dagster import AssetSelection, define_asset_job

yipit_data_sync_job = define_asset_job(
    name="yipit_data_sync_job",
    selection=AssetSelection.assets("yipit_data"),
)

trackstreet_data_sync_job = define_asset_job(
    name="trackstreet_data_sync_job",
    selection=AssetSelection.assets("trackstreet_data"),
)

listrak_full_sync_job = define_asset_job(
    name="listrak_full_sync_job",
    selection=AssetSelection.assets(
        "contact_email_activity",
        "contact_email_aggregate",
        "email_subscriber_activity",
        "email_unsubscribe_activity",
        "sms_activity",
        "sms_opt_outs",
        "sms_opt_ins",
    ),
)

salesforce_qa_data_sync_job = define_asset_job(
    name="salesforce_qa_data_sync_job",
    selection="salesforce_qa_sync",
)

salesforce_prod_data_sync_job = define_asset_job(
    name="salesforce_prod_data_sync_job",
    selection="salesforce_prod_sync",
)
