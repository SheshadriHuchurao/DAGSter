"""New Horizon Horizontal Demand and Supply Review Weekly 27 1 assets."""

from sharkninja.apac_supply_chain import new_horizon_constant
from sharkninja.apac_supply_chain.resources import new_horizon_pipeline

(
    new_horizon_h_d_and_s_review_weekly_27_1_daily_load,
    new_horizon_h_d_and_s_review_weekly_27_1_history_load,
) = new_horizon_pipeline.make_new_horizon_assets(
    config_name=new_horizon_constant.NH_H_D_AND_S_REVIEW_WEEKLY_27_1_CONFIG_NAME,
    daily_asset_name="new_horizon_h_d_and_s_review_weekly_27_1_daily_load",
    history_asset_name="new_horizon_h_d_and_s_review_weekly_27_1_history_load",
    daily_doc="Daily H D and S Review Weekly 27 1 load from SFTP to Snowflake.",
    history_doc="History H D and S Review Weekly 27 1 load from SFTP to Snowflake.",
)
