"""New Horizon 321 Truck Details assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_321_TRUCK_DETAILS_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_321_truck_details_daily_load,
    new_horizon_321_truck_details_history_load,
) = make_new_horizon_assets(
    config_name=NH_321_TRUCK_DETAILS_CONFIG_NAME,
    daily_asset_name="new_horizon_321_truck_details_daily_load",
    history_asset_name="new_horizon_321_truck_details_history_load",
    daily_doc="Daily New Horizon 321 Truck Details snapshot.",
    history_doc="Checkpointed New Horizon 321 Truck Details history.",
)
