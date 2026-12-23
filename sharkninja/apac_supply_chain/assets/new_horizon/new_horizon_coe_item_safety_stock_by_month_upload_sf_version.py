"""New Horizon COE Item Safety Stock By Month Upload SF Version assets."""

from sharkninja.apac_supply_chain import new_horizon_constant
from sharkninja.apac_supply_chain.resources import new_horizon_pipeline

(
    new_horizon_coe_item_safety_stock_by_month_upload_sf_version_daily_load,
    new_horizon_coe_item_safety_stock_by_month_upload_sf_version_history_load,
) = new_horizon_pipeline.make_new_horizon_assets(
    config_name=(
        new_horizon_constant.NH_COE_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_SF_VERSION_CONFIG_NAME
    ),
    daily_asset_name=(
        "new_horizon_coe_item_safety_stock_by_month_upload_sf_version_daily_load"
    ),
    history_asset_name=(
        "new_horizon_coe_item_safety_stock_by_month_upload_sf_version_history_load"
    ),
    daily_doc=("Daily COE Item Safety Stock By Month Upload SF Version load."),
    history_doc=(
        "History COE Item Safety Stock By Month Upload SF Version load."
    ),
)
