"""New Horizon COE Horizontal_Demand_and_Supply review monthly excess SF version assets."""

from sharkninja.apac_supply_chain import new_horizon_constant
from sharkninja.apac_supply_chain.resources import new_horizon_pipeline

(
    new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_load,
    new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_history_load,
) = new_horizon_pipeline.make_new_horizon_assets(
    config_name=(
        new_horizon_constant.NH_COE_H_D_AND_S_REVIEW_MONTHLY_EXCESS_SF_VERSION_CONFIG_NAME
    ),
    daily_asset_name=(
        "new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_load"
    ),
    history_asset_name=(
        "new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_history_load"
    ),
    daily_doc=(
        "Daily COE H_D_and_S review monthly excess SF version load from SFTP to "
        "Snowflake."
    ),
    history_doc=(
        "History COE H_D_and_S review monthly excess SF version load from SFTP to "
        "Snowflake."
    ),
)
