"""New Horizon NH ETA/ETD assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_EXP_ETA_ETD_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

new_horizon_exp_eta_etd_daily_load, new_horizon_exp_eta_etd_history_load = (
    make_new_horizon_assets(
        config_name=NH_EXP_ETA_ETD_CONFIG_NAME,
        daily_asset_name="new_horizon_exp_eta_etd_daily_load",
        history_asset_name="new_horizon_exp_eta_etd_history_load",
        daily_doc="Daily New Horizon ETA/ETD load from SFTP to Snowflake.",
        history_doc="Historical New Horizon ETA/ETD load from SFTP to Snowflake.",
    )
)
