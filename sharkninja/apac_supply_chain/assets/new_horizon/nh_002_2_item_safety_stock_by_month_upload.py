"""New Horizon 002_2 Item Safety Stock by Month Upload assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_002_2_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_002_2_item_safety_stock_by_month_upload_daily_load,
    new_horizon_002_2_item_safety_stock_by_month_upload_history_load,
) = make_new_horizon_assets(
    config_name=NH_002_2_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_CONFIG_NAME,
    daily_asset_name=(
        "new_horizon_002_2_item_safety_stock_by_month_upload_daily_load"
    ),
    history_asset_name=(
        "new_horizon_002_2_item_safety_stock_by_month_upload_history_load"
    ),
    daily_doc="Daily 002_2 item safety stock by month upload.",
    history_doc="Checkpointed 002_2 item safety stock by month upload history.",
)
