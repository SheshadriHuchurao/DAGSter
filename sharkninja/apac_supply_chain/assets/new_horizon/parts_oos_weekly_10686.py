"""New Horizon Parts OOS Weekly 10686 assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_PARTS_OOS_WEEKLY_10686_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_parts_oos_weekly_10686_daily_load,
    new_horizon_parts_oos_weekly_10686_history_load,
) = make_new_horizon_assets(
    config_name=NH_PARTS_OOS_WEEKLY_10686_CONFIG_NAME,
    daily_asset_name="new_horizon_parts_oos_weekly_10686_daily_load",
    history_asset_name="new_horizon_parts_oos_weekly_10686_history_load",
    daily_doc="Daily Parts OOS Weekly 10686 snapshot from New Horizons SFTP.",
    history_doc="Checkpointed Parts OOS Weekly 10686 history.",
)
