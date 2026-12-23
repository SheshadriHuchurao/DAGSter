"""New Horizon Test 3 Supplier Projections COE assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_TEST_3_SUPPLIER_PROJECTIONS_COE_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_test_3_supplier_projections_coe_daily_load,
    new_horizon_test_3_supplier_projections_coe_history_load,
) = make_new_horizon_assets(
    config_name=NH_TEST_3_SUPPLIER_PROJECTIONS_COE_CONFIG_NAME,
    daily_asset_name="new_horizon_test_3_supplier_projections_coe_daily_load",
    history_asset_name="new_horizon_test_3_supplier_projections_coe_history_load",
    daily_doc="Daily Test 3 Supplier Projections COE load from SFTP to Snowflake.",
    history_doc="History Test 3 Supplier Projections COE load from SFTP to Snowflake.",
)
