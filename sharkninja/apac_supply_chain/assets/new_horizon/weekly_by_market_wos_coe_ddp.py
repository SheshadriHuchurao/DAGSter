"""New Horizon Weekly by Market WOS COE DDP assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_WEEKLY_BY_MARKET_WOS_COE_DDP_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_weekly_by_market_wos_coe_ddp_daily_load,
    new_horizon_weekly_by_market_wos_coe_ddp_history_load,
) = make_new_horizon_assets(
    config_name=NH_WEEKLY_BY_MARKET_WOS_COE_DDP_CONFIG_NAME,
    daily_asset_name="new_horizon_weekly_by_market_wos_coe_ddp_daily_load",
    history_asset_name="new_horizon_weekly_by_market_wos_coe_ddp_history_load",
    daily_doc="Daily Weekly by Market WOS COE DDP load from SFTP to Snowflake.",
    history_doc="History Weekly by Market WOS COE DDP load from SFTP to Snowflake.",
)
