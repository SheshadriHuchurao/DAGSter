"""New Horizon 52-Week Plan Supply Ops COE assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_52_WEEK_PLAN_SUPPLY_OPS_COE_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_52_week_plan_supply_ops_coe_daily_load,
    new_horizon_52_week_plan_supply_ops_coe_history_load,
) = make_new_horizon_assets(
    config_name=NH_52_WEEK_PLAN_SUPPLY_OPS_COE_CONFIG_NAME,
    daily_asset_name="new_horizon_52_week_plan_supply_ops_coe_daily_load",
    history_asset_name="new_horizon_52_week_plan_supply_ops_coe_history_load",
    daily_doc=(
        "Daily 52-Week Plan Supply Ops COE load from SFTP to Snowflake."
    ),
    history_doc=(
        "Historical 52-Week Plan Supply Ops COE load from SFTP to Snowflake."
    ),
)
