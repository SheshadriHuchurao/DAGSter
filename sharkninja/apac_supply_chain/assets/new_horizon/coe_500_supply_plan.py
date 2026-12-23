"""New Horizon COE 500 Supply Plan assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_COE_500_SUPPLY_PLAN_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_coe_500_supply_plan_daily_load,
    new_horizon_coe_500_supply_plan_history_load,
) = make_new_horizon_assets(
    config_name=NH_COE_500_SUPPLY_PLAN_CONFIG_NAME,
    daily_asset_name="new_horizon_coe_500_supply_plan_daily_load",
    history_asset_name="new_horizon_coe_500_supply_plan_history_load",
    daily_doc="Daily COE 500 Supply Plan load from SFTP to Snowflake.",
    history_doc="History COE 500 Supply Plan load from SFTP to Snowflake.",
)
