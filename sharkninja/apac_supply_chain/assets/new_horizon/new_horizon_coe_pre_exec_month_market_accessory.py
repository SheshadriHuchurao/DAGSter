"""New Horizon COE Pre Exec Month Market Accessory assets."""

from sharkninja.apac_supply_chain import new_horizon_constant
from sharkninja.apac_supply_chain.resources import new_horizon_pipeline

(
    new_horizon_coe_pre_exec_month_market_accessory_daily_load,
    new_horizon_coe_pre_exec_month_market_accessory_history_load,
) = new_horizon_pipeline.make_new_horizon_assets(
    config_name=(
        new_horizon_constant.NH_COE_PRE_EXEC_MONTH_MARKET_ACCESSORY_CONFIG_NAME
    ),
    daily_asset_name=(
        "new_horizon_coe_pre_exec_month_market_accessory_daily_load"
    ),
    history_asset_name=(
        "new_horizon_coe_pre_exec_month_market_accessory_history_load"
    ),
    daily_doc=(
        "Daily COE Pre Exec Month Market Accessory "
        "load from SFTP to Snowflake."
    ),
    history_doc=(
        "Historical COE Pre Exec Month Market Accessory "
        "load from SFTP to Snowflake."
    ),
)
