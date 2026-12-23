"""New Horizon COE Global Inventory Projection SF Version assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_COE_GLOBAL_INVENTORY_PROJECTION_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_coe_global_inventory_projection_daily_load,
    new_horizon_coe_global_inventory_projection_history_load,
) = make_new_horizon_assets(
    config_name=NH_COE_GLOBAL_INVENTORY_PROJECTION_CONFIG_NAME,
    daily_asset_name="new_horizon_coe_global_inventory_projection_daily_load",
    history_asset_name="new_horizon_coe_global_inventory_projection_history_load",
    daily_doc="Daily COE global inventory projection load from SFTP to Snowflake.",
    history_doc="Historical COE global inventory projection load from SFTP to Snowflake.",
)
