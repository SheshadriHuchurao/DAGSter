"""New Horizon COE Version 007 NH Export Open PO ETA assets."""

from sharkninja.apac_supply_chain import new_horizon_constant
from sharkninja.apac_supply_chain.resources import new_horizon_pipeline

(
    new_horizon_coe_version_007_nh_export_open_po_eta_daily_load,
    new_horizon_coe_version_007_nh_export_open_po_eta_history_load,
) = new_horizon_pipeline.make_new_horizon_assets(
    config_name=(
        new_horizon_constant.NH_COE_VERSION_007_NH_EXPORT_OPEN_PO_ETA_CONFIG_NAME
    ),
    daily_asset_name=(
        "new_horizon_coe_version_007_nh_export_open_po_eta_daily_load"
    ),
    history_asset_name=(
        "new_horizon_coe_version_007_nh_export_open_po_eta_history_load"
    ),
    daily_doc=(
        "Daily COE Version 007 NH Export Open PO ETA load "
        "from SFTP to Snowflake."
    ),
    history_doc=(
        "History COE Version 007 NH Export Open PO ETA load "
        "from SFTP to Snowflake."
    ),
)
