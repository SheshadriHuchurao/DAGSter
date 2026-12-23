"""New Horizon COE Horizon D2C Total assets."""

from sharkninja.apac_supply_chain import new_horizon_constant
from sharkninja.apac_supply_chain.resources import new_horizon_pipeline

(
    new_horizon_coe_horizon_d2c_total_daily_load,
    new_horizon_coe_horizon_d2c_total_history_load,
) = new_horizon_pipeline.make_new_horizon_assets(
    config_name=(new_horizon_constant.NH_COE_HORIZON_D2C_TOTAL_CONFIG_NAME),
    daily_asset_name=("new_horizon_coe_horizon_d2c_total_daily_load"),
    history_asset_name=("new_horizon_coe_horizon_d2c_total_history_load"),
    daily_doc=("Daily COE Horizon D2C Total " "load from SFTP to Snowflake."),
    history_doc=(
        "Historical COE Horizon D2C Total " "load from SFTP to Snowflake."
    ),
)
