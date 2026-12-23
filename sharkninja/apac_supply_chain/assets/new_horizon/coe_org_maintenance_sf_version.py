"""New Horizon COE Org Maintenance SF Version assets."""

from sharkninja.apac_supply_chain.new_horizon_constant import (
    NH_COE_ORG_MAINTENANCE_SF_VERSION_CONFIG_NAME,
)
from sharkninja.apac_supply_chain.resources.new_horizon_pipeline import (
    make_new_horizon_assets,
)

(
    new_horizon_coe_org_maintenance_sf_version_daily_load,
    new_horizon_coe_org_maintenance_sf_version_history_load,
) = make_new_horizon_assets(
    config_name=NH_COE_ORG_MAINTENANCE_SF_VERSION_CONFIG_NAME,
    daily_asset_name="new_horizon_coe_org_maintenance_sf_version_daily_load",
    history_asset_name="new_horizon_coe_org_maintenance_sf_version_history_load",
    daily_doc="Daily COE Org Maintenance SF Version load.",
    history_doc="History COE Org Maintenance SF Version load.",
)
