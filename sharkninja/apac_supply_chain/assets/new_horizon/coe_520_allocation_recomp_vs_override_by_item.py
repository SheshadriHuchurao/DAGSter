"""New Horizon COE 520 Allocation Recomp vs Override by Item assets."""

from sharkninja.apac_supply_chain import new_horizon_constant
from sharkninja.apac_supply_chain.resources import new_horizon_pipeline

(
    new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_load,
    new_horizon_coe_520_allocation_recomp_vs_override_by_item_history_load,
) = new_horizon_pipeline.make_new_horizon_assets(
    config_name=(
        new_horizon_constant.NH_COE_520_ALLOCATION_RECOMP_VS_OVERRIDE_BY_ITEM_CONFIG_NAME
    ),
    daily_asset_name="new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_load",
    history_asset_name="new_horizon_coe_520_allocation_recomp_vs_override_by_item_history_load",
    daily_doc=(
        "Daily COE 520 Allocation Recomp vs Override by Item load from SFTP to Snowflake."
    ),
    history_doc=(
        "History COE 520 Allocation Recomp vs Override by Item load from SFTP to Snowflake."
    ),
)
