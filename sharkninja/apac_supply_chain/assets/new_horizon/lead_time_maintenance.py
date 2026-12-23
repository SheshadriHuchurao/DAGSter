"""New Horizon Lead Time Maintenance assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_LEAD_TIME_MAINTENANCE_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_lead_time_maintenance_daily_load,
    new_horizon_lead_time_maintenance_history_load,
) = make_new_horizon_assets(
    config_name=NH_LEAD_TIME_MAINTENANCE_CONFIG_NAME,
    daily_asset_name="new_horizon_lead_time_maintenance_daily_load",
    history_asset_name="new_horizon_lead_time_maintenance_history_load",
    daily_doc="Daily Lead Time Maintenance snapshot from New Horizons SFTP.",
    history_doc="Checkpointed Lead Time Maintenance history from New Horizons SFTP.",
)
