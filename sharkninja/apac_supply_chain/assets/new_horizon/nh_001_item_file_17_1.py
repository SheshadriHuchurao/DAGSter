"""New Horizon 001 Item File 17-1 assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_001_ITEM_FILE_17_1_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_001_item_file_17_1_daily_load,
    new_horizon_001_item_file_17_1_history_load,
) = make_new_horizon_assets(
    config_name=NH_001_ITEM_FILE_17_1_CONFIG_NAME,
    daily_asset_name="new_horizon_001_item_file_17_1_daily_load",
    history_asset_name="new_horizon_001_item_file_17_1_history_load",
    daily_doc="Daily New Horizon 001 Item File 17-1 load.",
    history_doc="History New Horizon 001 Item File 17-1 load.",
)
