# pylint: disable=assignment-from-no-return,too-many-lines
"""Dagster definitions for the APAC Supply Chain project."""

import dagster
from dagster import (
    Definitions,
    EnvVar,
    ScheduleDefinition,
    define_asset_job,
    load_assets_from_package_module,
)
from sharkninja.apac_supply_chain import assets as project_assets
from sharkninja.apac_supply_chain import constants
from sharkninja.apac_supply_chain.light_source_constant import (
    CBOM_SYNC_JOB_CONFIG,
)
from sharkninja.apac_supply_chain.resources import etl
from sharkninja.common import division, env_id, sftp, utils

# Load assets for APAC
all_assets = load_assets_from_package_module(
    project_assets, group_name=constants.GROUP_NAME
)

# Define CAT job
apac_cat_refresh_job = define_asset_job(
    name="apac_cat_refresh_job",
    selection=["cat_sharepoint_to_s3", "cat_s3_to_snowflake"],
)

# Define CAT unified job
apac_cat_unified_refresh_job = define_asset_job(
    name="apac_cat_unified_refresh_job",
    selection=["cat_sharepoint_to_s3_unified", "cat_s3_to_snowflake_unified"],
)

# Define CBOM job
apac_cbom_refresh_job = define_asset_job(
    name="apac_cbom_refresh_job",
    selection=["cbom_sharepoint_to_s3", "cbom_s3_to_snowflake"],
)

# Define Cosmos Material Cost job
apac_cosmos_material_refresh_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="cosmos_material_refresh_job",
    assets=dagster.AssetSelection.keys(
        "cosmos_material_sharepoint_to_s3",
        "cosmos_material_s3_to_snowflake",
    ),
)

# Define Tariff daily refresh job
apac_tariff_daily_refresh_job = define_asset_job(
    name="apac_tariff_daily_refresh_job",
    selection=["tariff_sharepoint_to_s3", "tariff_s3_to_snowflake"],
)

# Define Tariff forced labor daily refresh job
apac_tariff_forced_labor_daily_refresh_job = define_asset_job(
    name="apac_tariff_forced_labor_daily_refresh_job",
    selection=[
        "tariff_forced_labor_sharepoint_to_s3",
        "tariff_forced_labor_s3_to_snowflake",
    ],
)

# Define Tariff forced labor history job
apac_tariff_forced_labor_history_refresh_job = define_asset_job(
    name="apac_tariff_forced_labor_history_refresh_job",
    selection=[
        "tariff_forced_labor_history_sharepoint_to_s3",
        "tariff_forced_labor_history_s3_to_snowflake",
    ],
)

# Define Tariff history job
apac_tariff_history_refresh_job = define_asset_job(
    name="apac_tariff_history_refresh_job",
    selection=[
        "tariff_history_sharepoint_to_s3",
        "tariff_history_s3_to_snowflake",
    ],
)

# Define Supplier Mapping job
apac_supplier_mapping_refresh_job = define_asset_job(
    name="apac_supplier_mapping_refresh_job",
    selection=["sm_sftp_to_s3", "sm_s3_to_snowflake"],
)

# Define Sub Category job
apac_sub_category_refresh_job = define_asset_job(
    name="apac_sub_category_refresh_job",
    selection=["sub_cat_sharepoint_to_s3", "sub_cat_s3_to_snowflake"],
)

# Define fpo history Mapping job
apac_fpo_history_refresh_job = define_asset_job(
    name="apac_fpo_history_refresh_job",
    selection=["fpo_sharepoint_to_s3", "fpo_s3_to_snowflake"],
)

# Define All Project Tracker job
apac_all_project_tracker_refresh_job = define_asset_job(
    name="apac_all_project_tracker_refresh_job",
    selection=[
        "project_tracker_sharepoint_to_s3",
        "project_tracker_s3_to_snowflake",
    ],
)

# Define fpo_daily refresh Tracker job
apac_fpo_daily_refresh_job = define_asset_job(
    name="apac_fpo_daily_refresh_job",
    selection=[
        "fpo_daily_sharepoint_to_s3",
        "fpo_daily_s3_to_snowflake",
    ],
)

# Define fpo_weekly full refresh job
apac_fpo_weekly_refresh_job = define_asset_job(
    name="apac_fpo_weekly_refresh_job",
    selection=[
        "fpo_weekly_sharepoint_to_s3",
        "fpo_weekly_s3_to_snowflake",
    ],
)

# Define PO SO refresh job
apac_po_so_refresh_job = define_asset_job(
    name="apac_po_so_refresh_job",
    selection=[
        "po_so_sftp_to_s3_raw",
        "po_so_raw_to_processed",
        "po_so_s3_to_snowflake",
    ],
)

# Define China SRM Container Loading refresh job
apac_srm_container_refresh_job = define_asset_job(
    name="apac_srm_container_refresh_job",
    selection=[
        "srm_container_sftp_to_s3_raw",
        "srm_container_raw_to_processed",
        "srm_container_s3_to_snowflake",
    ],
)

# Define TMS Tooling List refresh job
apac_tms_tooling_list_daily_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="tms_tooling_list_daily_job",
    assets=dagster.AssetSelection.keys("tms_tooling_list_daily_load"),
)

# Define generic VAVE framework job
apac_vave_refresh_job = define_asset_job(
    name="apac_vave_refresh_job",
    selection=["vave_sharepoint_to_s3", "vave_s3_to_snowflake"],
)

# Define LightSource supplier-only push job
apac_lightsource_supplier_sync_job = define_asset_job(
    name="apac_lightsource_supplier_sync_job",
    selection=["lightsource_supplier_delta_sync"],
)

# Define LightSource item-only push job
apac_lightsource_item_sync_job = define_asset_job(
    name="apac_lightsource_item_sync_job",
    selection=["lightsource_item_delta_sync"],
)

# Define on-demand backfill job for existing Snowflake-origin item markers.
apac_lightsource_item_source_backfill_job = define_asset_job(
    name="apac_lightsource_item_source_backfill_job",
    selection=["lightsource_item_delta_sync"],
    config={
        "ops": {
            "lightsource_item_delta_sync": {
                "config": {
                    "full_refresh": True,
                    "hash_skip_enabled": False,
                    "dry_run": False,
                }
            }
        }
    },
)

# Define New Horizon H D and S Review Weekly 27 1 daily/history jobs
apac_new_horizon_h_d_and_s_review_weekly_27_1_daily_job = define_asset_job(
    name="apac_new_horizon_h_d_and_s_review_weekly_27_1_daily_job",
    selection=["new_horizon_h_d_and_s_review_weekly_27_1_daily_load"],
)

apac_new_horizon_h_d_and_s_review_weekly_27_1_history_job = define_asset_job(
    name="apac_new_horizon_h_d_and_s_review_weekly_27_1_history_job",
    selection=["new_horizon_h_d_and_s_review_weekly_27_1_history_load"],
)

# Define New Horizon COE H_D_and_S Review Monthly Excess SF Version daily/history jobs
apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_job = define_asset_job(
    name=(
        "apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_job"
    ),
    selection=[
        "new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_load"
    ],
)

apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_history_job = define_asset_job(
    name=(
        "apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_history_job"
    ),
    selection=[
        "new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_history_load"
    ],
)

# Define New Horizon COE 520 Allocation Recomp vs Override by Item daily/history jobs
apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_job = define_asset_job(
    name=(
        "apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_job"
    ),
    selection=[
        "new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_load"
    ],
)

apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_history_job = define_asset_job(
    name=(
        "apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_history_job"
    ),
    selection=[
        "new_horizon_coe_520_allocation_recomp_vs_override_by_item_history_load"
    ],
)


# Define LightSource CBOM pull job
apac_lightsource_cbom_sync_job = define_asset_job(
    name="apac_lightsource_cbom_sync_job",
    selection=["lightsource_cbom_sync"],
    config={
        "ops": {
            "lightsource_cbom_sync": {
                "config": CBOM_SYNC_JOB_CONFIG,
            }
        }
    },
)
# Define New Horizon NH Capacity daily/history jobs
apac_new_horizon_capacity_daily_job = define_asset_job(
    name="apac_new_horizon_capacity_daily_job",
    selection=["new_horizon_capacity_daily_load"],
)

apac_new_horizon_capacity_history_job = define_asset_job(
    name="apac_new_horizon_capacity_history_job",
    selection=["new_horizon_capacity_history_load"],
)

# Define New Horizon Lead Time Maintenance daily/history jobs
apac_new_horizon_lead_time_maintenance_daily_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="new_horizon_lead_time_maintenance_daily_job",
    assets=dagster.AssetSelection.keys(
        "new_horizon_lead_time_maintenance_daily_load"
    ),
)

apac_new_horizon_lead_time_maintenance_history_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="new_horizon_lead_time_maintenance_history_job",
    assets=dagster.AssetSelection.keys(
        "new_horizon_lead_time_maintenance_history_load"
    ),
)

# Define New Horizon Parts OOS Weekly 10686 daily/history jobs
apac_new_horizon_parts_oos_weekly_10686_daily_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="new_horizon_parts_oos_weekly_10686_daily_job",
    assets=dagster.AssetSelection.keys(
        "new_horizon_parts_oos_weekly_10686_daily_load"
    ),
)

apac_new_horizon_parts_oos_weekly_10686_history_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="new_horizon_parts_oos_weekly_10686_history_job",
    assets=dagster.AssetSelection.keys(
        "new_horizon_parts_oos_weekly_10686_history_load"
    ),
)

# Define New Horizon 321 Truck Details daily/history jobs
apac_new_horizon_321_truck_details_daily_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="new_horizon_321_truck_details_daily_job",
    assets=dagster.AssetSelection.keys(
        "new_horizon_321_truck_details_daily_load"
    ),
)

apac_new_horizon_321_truck_details_history_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="new_horizon_321_truck_details_history_job",
    assets=dagster.AssetSelection.keys(
        "new_horizon_321_truck_details_history_load"
    ),
)

# Define New Horizon COE Org Maintenance SF Version daily/history jobs
apac_new_horizon_coe_org_maintenance_sf_version_daily_job = (
    utils.define_asset_job(
        domain_name=division.DomainName("apac"),
        job_name_end="new_horizon_coe_org_maintenance_sf_version_daily_job",
        assets=dagster.AssetSelection.keys(
            "new_horizon_coe_org_maintenance_sf_version_daily_load"
        ),
    )
)

apac_new_horizon_coe_org_maintenance_sf_version_history_job = (
    utils.define_asset_job(
        domain_name=division.DomainName("apac"),
        job_name_end="new_horizon_coe_org_maintenance_sf_version_history_job",
        assets=dagster.AssetSelection.keys(
            "new_horizon_coe_org_maintenance_sf_version_history_load"
        ),
    )
)

# Define New Horizon NH ETA/ETD daily/history jobs
apac_new_horizon_exp_eta_etd_daily_job = define_asset_job(
    name="apac_new_horizon_exp_eta_etd_daily_job",
    selection=["new_horizon_exp_eta_etd_daily_load"],
)

apac_new_horizon_exp_eta_etd_history_job = define_asset_job(
    name="apac_new_horizon_exp_eta_etd_history_job",
    selection=["new_horizon_exp_eta_etd_history_load"],
)

# Define New Horizon COE Global Inventory Projection daily/history jobs
apac_new_horizon_coe_global_inventory_projection_daily_job = define_asset_job(
    name="apac_new_horizon_coe_global_inventory_projection_daily_job",
    selection=["new_horizon_coe_global_inventory_projection_daily_load"],
)

apac_new_horizon_coe_global_inventory_projection_history_job = (
    define_asset_job(
        name="apac_new_horizon_coe_global_inventory_projection_history_job",
        selection=["new_horizon_coe_global_inventory_projection_history_load"],
    )
)

# Define New Horizon COE Suggested POS daily/history jobs
apac_new_horizon_pos_daily_job = define_asset_job(
    name="apac_new_horizon_pos_daily_job",
    selection=["new_horizon_pos_daily_load"],
)

apac_new_horizon_pos_history_job = define_asset_job(
    name="apac_new_horizon_pos_history_job",
    selection=["new_horizon_pos_history_load"],
)

# Define New Horizon Weekly by Market WOS COE daily/history jobs
apac_new_horizon_weekly_by_market_wos_coe_daily_job = define_asset_job(
    name="apac_new_horizon_weekly_by_market_wos_coe_daily_job",
    selection=["new_horizon_weekly_by_market_wos_coe_daily_load"],
)

apac_new_horizon_weekly_by_market_wos_coe_history_job = define_asset_job(
    name="apac_new_horizon_weekly_by_market_wos_coe_history_job",
    selection=["new_horizon_weekly_by_market_wos_coe_history_load"],
)

# Define New Horizon Weekly by Market WOS COE DDP daily/history jobs
apac_new_horizon_weekly_by_market_wos_coe_ddp_daily_job = define_asset_job(
    name="apac_new_horizon_weekly_by_market_wos_coe_ddp_daily_job",
    selection=["new_horizon_weekly_by_market_wos_coe_ddp_daily_load"],
)

apac_new_horizon_weekly_by_market_wos_coe_ddp_history_job = define_asset_job(
    name="apac_new_horizon_weekly_by_market_wos_coe_ddp_history_job",
    selection=["new_horizon_weekly_by_market_wos_coe_ddp_history_load"],
)

# Define New Horizon COE 500 Supply Plan daily/history jobs
apac_new_horizon_coe_500_supply_plan_daily_job = define_asset_job(
    name="apac_new_horizon_coe_500_supply_plan_daily_job",
    selection=["new_horizon_coe_500_supply_plan_daily_load"],
)

apac_new_horizon_coe_500_supply_plan_history_job = define_asset_job(
    name="apac_new_horizon_coe_500_supply_plan_history_job",
    selection=["new_horizon_coe_500_supply_plan_history_load"],
)

# Define New Horizon Test 3 Supplier Projections COE daily/history jobs
apac_new_horizon_test_3_supplier_projections_coe_daily_job = define_asset_job(
    name="apac_new_horizon_test_3_supplier_projections_coe_daily_job",
    selection=["new_horizon_test_3_supplier_projections_coe_daily_load"],
)

apac_new_horizon_test_3_supplier_projections_coe_history_job = (
    define_asset_job(
        name="apac_new_horizon_test_3_supplier_projections_coe_history_job",
        selection=["new_horizon_test_3_supplier_projections_coe_history_load"],
    )
)

# Define New Horizon 52-Week Plan Supply Ops COE daily/history jobs
apac_new_horizon_52_week_plan_supply_ops_coe_daily_job = define_asset_job(
    name="apac_new_horizon_52_week_plan_supply_ops_coe_daily_job",
    selection=["new_horizon_52_week_plan_supply_ops_coe_daily_load"],
)

apac_new_horizon_52_week_plan_supply_ops_coe_history_job = define_asset_job(
    name="apac_new_horizon_52_week_plan_supply_ops_coe_history_job",
    selection=["new_horizon_52_week_plan_supply_ops_coe_history_load"],
)
apac_new_horizon_coe_pre_exec_month_market_model_daily_job = define_asset_job(
    name="apac_new_horizon_coe_pre_exec_month_market_model_daily_job",
    selection=["new_horizon_coe_pre_exec_month_market_model_daily_load"],
)

apac_new_horizon_coe_pre_exec_month_market_model_history_job = (
    define_asset_job(
        name="apac_new_horizon_coe_pre_exec_month_market_model_history_job",
        selection=["new_horizon_coe_pre_exec_month_market_model_history_load"],
    )
)
apac_new_horizon_coe_item_safety_stock_by_month_upload_sf_version_daily_job = define_asset_job(
    name=(
        "apac_new_horizon_coe_item_safety_stock_by_month_upload_sf_version_daily_job"
    ),
    selection=[
        "new_horizon_coe_item_safety_stock_by_month_upload_sf_version_daily_load"
    ],
)

apac_new_horizon_coe_item_safety_stock_by_month_upload_sf_version_history_job = define_asset_job(
    name=(
        "apac_new_horizon_coe_item_safety_stock_by_month_upload_sf_version_history_job"
    ),
    selection=[
        "new_horizon_coe_item_safety_stock_by_month_upload_sf_version_history_load"
    ],
)

apac_new_horizon_002_2_item_safety_stock_by_month_upload_daily_job = (
    utils.define_asset_job(
        domain_name=division.DomainName("apac"),
        job_name_end=(
            "new_horizon_002_2_item_safety_stock_by_month_upload_daily_job"
        ),
        assets=dagster.AssetSelection.keys(
            "new_horizon_002_2_item_safety_stock_by_month_upload_daily_load"
        ),
    )
)

apac_new_horizon_002_2_item_safety_stock_by_month_upload_history_job = (
    utils.define_asset_job(
        domain_name=division.DomainName("apac"),
        job_name_end=(
            "new_horizon_002_2_item_safety_stock_by_month_upload_history_job"
        ),
        assets=dagster.AssetSelection.keys(
            "new_horizon_002_2_item_safety_stock_by_month_upload_history_load"
        ),
    )
)

apac_new_horizon_001_item_file_17_1_daily_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="new_horizon_001_item_file_17_1_daily_job",
    assets=dagster.AssetSelection.keys(
        "new_horizon_001_item_file_17_1_daily_load"
    ),
)

apac_new_horizon_001_item_file_17_1_history_job = utils.define_asset_job(
    domain_name=division.DomainName("apac"),
    job_name_end="new_horizon_001_item_file_17_1_history_job",
    assets=dagster.AssetSelection.keys(
        "new_horizon_001_item_file_17_1_history_load"
    ),
)

apac_new_horizon_coe_version_007_nh_export_open_po_eta_daily_job = define_asset_job(
    name="apac_new_horizon_coe_version_007_nh_export_open_po_eta_daily_job",
    selection=["new_horizon_coe_version_007_nh_export_open_po_eta_daily_load"],
)

apac_new_horizon_coe_version_007_nh_export_open_po_eta_history_job = define_asset_job(
    name="apac_new_horizon_coe_version_007_nh_export_open_po_eta_history_job",
    selection=[
        "new_horizon_coe_version_007_nh_export_open_po_eta_history_load"
    ],
)
# Define New Horizon COE H D and S Review Monthly SF Version jobs
apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_daily_job = (
    define_asset_job(
        name=(
            "apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_"
            "daily_job"
        ),
        selection=[
            "new_horizon_coe_h_d_and_s_review_monthly_sf_version_daily_load"
        ],
    )
)

apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_history_job = (
    define_asset_job(
        name=(
            "apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_"
            "history_job"
        ),
        selection=[
            "new_horizon_coe_h_d_and_s_review_monthly_sf_version_history_load"
        ],
    )
)

# Define New Horizon COE Horizon D2C Total daily/history jobs
apac_new_horizon_coe_horizon_d2c_total_daily_job = define_asset_job(
    name="apac_new_horizon_coe_horizon_d2c_total_daily_job",
    selection=["new_horizon_coe_horizon_d2c_total_daily_load"],
)

apac_new_horizon_coe_horizon_d2c_total_history_job = define_asset_job(
    name="apac_new_horizon_coe_horizon_d2c_total_history_job",
    selection=["new_horizon_coe_horizon_d2c_total_history_load"],
)

apac_new_horizon_coe_pre_exec_month_market_accessory_daily_job = (
    define_asset_job(
        name="apac_new_horizon_coe_pre_exec_month_market_accessory_daily_job",
        selection=[
            "new_horizon_coe_pre_exec_month_market_accessory_daily_load"
        ],
    )
)

apac_new_horizon_coe_pre_exec_month_market_accessory_history_job = define_asset_job(
    name="apac_new_horizon_coe_pre_exec_month_market_accessory_history_job",
    selection=["new_horizon_coe_pre_exec_month_market_accessory_history_load"],
)

# Define combined job for all assets
apac_all_assets_job = define_asset_job(
    name="apac_all_assets_job",
    selection=[
        "cat_sharepoint_to_s3",
        "cat_s3_to_snowflake",
        "cbom_sharepoint_to_s3",
        "cbom_s3_to_snowflake",
        "cosmos_material_sharepoint_to_s3",
        "cosmos_material_s3_to_snowflake",
        "tariff_sharepoint_to_s3",
        "tariff_s3_to_snowflake",
        "sm_sftp_to_s3",
        "sm_s3_to_snowflake",
        "sub_cat_sharepoint_to_s3",
        "sub_cat_s3_to_snowflake",
        "fpo_sharepoint_to_s3",
        "fpo_s3_to_snowflake",
        "project_tracker_sharepoint_to_s3",
        "project_tracker_s3_to_snowflake",
        "fpo_daily_sharepoint_to_s3",
        "fpo_daily_s3_to_snowflake",
        "fpo_weekly_sharepoint_to_s3",
        "fpo_weekly_s3_to_snowflake",
        "po_so_sftp_to_s3_raw",
        "po_so_raw_to_processed",
        "po_so_s3_to_snowflake",
        "tms_tooling_list_daily_load",
        "srm_container_sftp_to_s3_raw",
        "srm_container_raw_to_processed",
        "srm_container_s3_to_snowflake",
        "vave_sharepoint_to_s3",
        "vave_s3_to_snowflake",
        "new_horizon_capacity_daily_load",
        "new_horizon_exp_eta_etd_daily_load",
        "new_horizon_coe_global_inventory_projection_daily_load",
        "new_horizon_52_week_plan_supply_ops_coe_daily_load",
        "new_horizon_weekly_by_market_wos_coe_daily_load",
        "new_horizon_weekly_by_market_wos_coe_ddp_daily_load",
        "new_horizon_coe_500_supply_plan_daily_load",
        "new_horizon_test_3_supplier_projections_coe_daily_load",
        "new_horizon_capacity_history_load",
        "new_horizon_exp_eta_etd_history_load",
        "new_horizon_coe_global_inventory_projection_history_load",
        "new_horizon_52_week_plan_supply_ops_coe_history_load",
        "new_horizon_weekly_by_market_wos_coe_history_load",
        "new_horizon_weekly_by_market_wos_coe_ddp_history_load",
        "new_horizon_coe_500_supply_plan_history_load",
        "new_horizon_test_3_supplier_projections_coe_history_load",
        "new_horizon_pos_daily_load",
        "new_horizon_pos_history_load",
        "new_horizon_h_d_and_s_review_weekly_27_1_daily_load",
        "new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_load",
        "new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_load",
        "new_horizon_coe_520_allocation_recomp_vs_override_by_item_history_load",
        "new_horizon_h_d_and_s_review_weekly_27_1_history_load",
        "new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_history_load",
        "new_horizon_coe_pre_exec_month_market_accessory_daily_load",
        "new_horizon_coe_pre_exec_month_market_accessory_history_load",
        "new_horizon_coe_pre_exec_month_market_model_daily_load",
        "new_horizon_coe_pre_exec_month_market_model_history_load",
        "new_horizon_coe_item_safety_stock_by_month_upload_sf_version_daily_load",
        "new_horizon_coe_item_safety_stock_by_month_upload_sf_version_history_load",
        "new_horizon_coe_version_007_nh_export_open_po_eta_daily_load",
        "new_horizon_coe_version_007_nh_export_open_po_eta_history_load",
        "new_horizon_coe_h_d_and_s_review_monthly_sf_version_daily_load",
        "new_horizon_coe_h_d_and_s_review_monthly_sf_version_history_load",
        "new_horizon_coe_horizon_d2c_total_daily_load",
        "new_horizon_coe_horizon_d2c_total_history_load",
    ],
)

# Define CAT schedule
apac_cat_refresh_schedule = ScheduleDefinition(
    name="apac_cat_refresh_job_schedule",
    job=apac_cat_refresh_job,
    cron_schedule="0 * * * *",  # Every hour
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define CAT unified schedule
apac_cat_unified_refresh_schedule = ScheduleDefinition(
    name="apac_cat_unified_refresh_job_schedule",
    job=apac_cat_unified_refresh_job,
    cron_schedule="0 * * * *",  # Every hour
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define CBOM schedule
apac_cbom_refresh_schedule = ScheduleDefinition(
    name="apac_cbom_refresh_job_schedule",
    job=apac_cbom_refresh_job,
    cron_schedule="0 22 * * *",  # 10 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define Cosmos Material Cost schedule
apac_cosmos_material_refresh_schedule = ScheduleDefinition(
    name="apac_cosmos_material_refresh_job_schedule",
    job=apac_cosmos_material_refresh_job,
    cron_schedule="0 22 * * *",  # 10 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define Tariff daily refresh schedule
apac_tariff_daily_refresh_schedule = ScheduleDefinition(
    name="apac_tariff_daily_refresh_job_schedule",
    job=apac_tariff_daily_refresh_job,
    cron_schedule="0 22 * * *",  # 10 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define Tariff forced labor daily refresh schedule
apac_tariff_forced_labor_daily_refresh_schedule = ScheduleDefinition(
    name="apac_tariff_forced_labor_daily_refresh_job_schedule",
    job=apac_tariff_forced_labor_daily_refresh_job,
    cron_schedule="0 22 * * *",  # 10 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define Tariff forced labor history schedule
apac_tariff_forced_labor_history_refresh_schedule = ScheduleDefinition(
    name="apac_tariff_forced_labor_history_refresh_job_schedule",
    job=apac_tariff_forced_labor_history_refresh_job,
    cron_schedule="0 10 * * 1",  # Monday 10 AM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define Tariff history schedule
apac_tariff_history_refresh_schedule = ScheduleDefinition(
    name="apac_tariff_history_refresh_job_schedule",
    job=apac_tariff_history_refresh_job,
    cron_schedule="0 10 * * 1",  # Monday 10 AM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define Supplier Mapping schedule
apac_supplier_mapping_refresh_schedule = ScheduleDefinition(
    name="apac_supplier_mapping_refresh_schedule",
    job=apac_supplier_mapping_refresh_job,
    cron_schedule="0 22 * * *",  # 10 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define Sub Category schedule
apac_sub_category_refresh_schedule = ScheduleDefinition(
    name="apac_sub_category_refresh_schedule",
    job=apac_sub_category_refresh_job,
    cron_schedule="0 22 * * *",  # 10 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define FPO History schedule
apac_fpo_history_refresh_schedule = ScheduleDefinition(
    name="apac_fpo_history_refresh_schedule",
    job=apac_fpo_history_refresh_job,
    cron_schedule="30 23 * * *",  # Every day at 11.30PM China Time Zone
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define Supplier Mapping schedule
apac_all_project_tracker_schedule = ScheduleDefinition(
    name="apac_all_project_tracker_schedule",
    job=apac_all_project_tracker_refresh_job,
    cron_schedule="0 22 * * *",  # 10 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define fpo_daily refresh Tracker schedule
apac_fpo_daily_refresh_schedule = ScheduleDefinition(
    name="apac_fpo_daily_refresh_schedule",
    job=apac_fpo_daily_refresh_job,
    cron_schedule="0 22 * * *",  # 10 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define fpo_weekly full refresh schedule
apac_fpo_weekly_refresh_schedule = ScheduleDefinition(
    name="apac_fpo_weekly_refresh_schedule",
    job=apac_fpo_weekly_refresh_job,
    cron_schedule="0 1 * * 6",  # Saturday 1 AM China time (Friday night)
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define PO SO refresh schedule
apac_po_so_refresh_schedule = ScheduleDefinition(
    name="apac_po_so_refresh_schedule",
    job=apac_po_so_refresh_job,
    cron_schedule="30 8,14 * * *",  # 8:30 AM and 2:30 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define China SRM Container Loading refresh schedule
apac_srm_container_refresh_schedule = ScheduleDefinition(
    name="apac_srm_container_refresh_schedule",
    job=apac_srm_container_refresh_job,
    cron_schedule="0 10 * * *",  # 10 AM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define generic VAVE framework schedule
apac_vave_refresh_schedule = ScheduleDefinition(
    name="apac_vave_refresh_schedule",
    job=apac_vave_refresh_job,
    cron_schedule="0 * * * *",  # Every hour
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define LightSource supplier-only schedule (daily incremental at 10 PM China time)
apac_lightsource_supplier_sync_schedule = ScheduleDefinition(
    name="apac_lightsource_supplier_sync_schedule",
    job=apac_lightsource_supplier_sync_job,
    cron_schedule="0 22 * * *",  # 10 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon NH Capacity schedules
apac_new_horizon_capacity_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_capacity_daily_schedule",
    job=apac_new_horizon_capacity_daily_job,
    cron_schedule="0 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

# Define LightSource item-only schedule (daily incremental at 11 PM China time)
apac_lightsource_item_sync_schedule = ScheduleDefinition(
    name="apac_lightsource_item_sync_schedule",
    job=apac_lightsource_item_sync_job,
    cron_schedule="0 23 * * *",  # 11 PM China time
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define LightSource CBOM migration schedule (every 6 hours Eastern time)
apac_lightsource_cbom_sync_schedule = ScheduleDefinition(
    name="apac_lightsource_cbom_sync_schedule",
    job=apac_lightsource_cbom_sync_job,
    cron_schedule="0 */6 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_capacity_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_capacity_history_schedule",
    job=apac_new_horizon_capacity_history_job,
    cron_schedule="0 10 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon Lead Time Maintenance schedules
apac_new_horizon_lead_time_maintenance_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_lead_time_maintenance_daily_schedule",
    job=apac_new_horizon_lead_time_maintenance_daily_job,
    cron_schedule="15 14 * * 1-5",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_lead_time_maintenance_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_lead_time_maintenance_history_schedule",
    job=apac_new_horizon_lead_time_maintenance_history_job,
    cron_schedule="15 14 * * 1-5",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon Parts OOS Weekly 10686 schedules
apac_new_horizon_parts_oos_weekly_10686_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_parts_oos_weekly_10686_daily_schedule",
    job=apac_new_horizon_parts_oos_weekly_10686_daily_job,
    cron_schedule="15 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_parts_oos_weekly_10686_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_parts_oos_weekly_10686_history_schedule",
    job=apac_new_horizon_parts_oos_weekly_10686_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon 321 Truck Details schedules
apac_new_horizon_321_truck_details_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_321_truck_details_daily_schedule",
    job=apac_new_horizon_321_truck_details_daily_job,
    cron_schedule="15 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_321_truck_details_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_321_truck_details_history_schedule",
    job=apac_new_horizon_321_truck_details_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon COE Org Maintenance SF Version schedules
apac_new_horizon_coe_org_maintenance_sf_version_daily_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_coe_org_maintenance_sf_version_daily_schedule",
        job=apac_new_horizon_coe_org_maintenance_sf_version_daily_job,
        cron_schedule="15 14 * * *",
        execution_timezone="America/New_York",
        default_status=env_id.default_schedule_status,
    )
)

apac_new_horizon_coe_org_maintenance_sf_version_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_org_maintenance_sf_version_history_schedule",
    job=apac_new_horizon_coe_org_maintenance_sf_version_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon NH ETA/ETD schedules
apac_new_horizon_exp_eta_etd_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_exp_eta_etd_daily_schedule",
    job=apac_new_horizon_exp_eta_etd_daily_job,
    cron_schedule="0 10,17 * * *",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_exp_eta_etd_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_exp_eta_etd_history_schedule",
    job=apac_new_horizon_exp_eta_etd_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon COE Global Inventory Projection schedules
apac_new_horizon_coe_global_inventory_projection_daily_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_coe_global_inventory_projection_daily_schedule",
        job=apac_new_horizon_coe_global_inventory_projection_daily_job,
        cron_schedule="0 14 * * *",
        execution_timezone="America/New_York",
        default_status=env_id.default_schedule_status,
    )
)

apac_new_horizon_coe_global_inventory_projection_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_global_inventory_projection_history_schedule",
    job=apac_new_horizon_coe_global_inventory_projection_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon COE Suggested POS schedules
apac_new_horizon_pos_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_pos_daily_schedule",
    job=apac_new_horizon_pos_daily_job,
    cron_schedule="30 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_pos_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_pos_history_schedule",
    job=apac_new_horizon_pos_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon Weekly by Market WOS COE schedules
apac_new_horizon_weekly_by_market_wos_coe_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_weekly_by_market_wos_coe_daily_schedule",
    job=apac_new_horizon_weekly_by_market_wos_coe_daily_job,
    cron_schedule="0 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_weekly_by_market_wos_coe_history_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_weekly_by_market_wos_coe_history_schedule",
        job=apac_new_horizon_weekly_by_market_wos_coe_history_job,
        cron_schedule="0 */6 * * 1",
        execution_timezone="Asia/Shanghai",
        default_status=env_id.default_schedule_status,
    )
)

# Define New Horizon Weekly by Market WOS COE DDP schedules
apac_new_horizon_weekly_by_market_wos_coe_ddp_daily_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_weekly_by_market_wos_coe_ddp_daily_schedule",
        job=apac_new_horizon_weekly_by_market_wos_coe_ddp_daily_job,
        cron_schedule="0 10,17 * * *",
        execution_timezone="Asia/Shanghai",
        default_status=env_id.default_schedule_status,
    )
)

apac_new_horizon_weekly_by_market_wos_coe_ddp_history_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_weekly_by_market_wos_coe_ddp_history_schedule",
        job=apac_new_horizon_weekly_by_market_wos_coe_ddp_history_job,
        cron_schedule="0 */6 * * 1",
        execution_timezone="Asia/Shanghai",
        default_status=env_id.default_schedule_status,
    )
)

# Define New Horizon COE 500 Supply Plan schedules
apac_new_horizon_coe_500_supply_plan_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_500_supply_plan_daily_schedule",
    job=apac_new_horizon_coe_500_supply_plan_daily_job,
    cron_schedule="0 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_coe_500_supply_plan_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_500_supply_plan_history_schedule",
    job=apac_new_horizon_coe_500_supply_plan_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define TMS Tooling List schedule
apac_tms_tooling_list_daily_schedule = ScheduleDefinition(
    name="apac_tms_tooling_list_daily_schedule",
    job=apac_tms_tooling_list_daily_job,
    cron_schedule="0 14 * * *",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon Test 3 Supplier Projections COE schedules
apac_new_horizon_test_3_supplier_projections_coe_daily_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_test_3_supplier_projections_coe_daily_schedule",
        job=apac_new_horizon_test_3_supplier_projections_coe_daily_job,
        cron_schedule="30 14 * * *",
        execution_timezone="America/New_York",
        default_status=env_id.default_schedule_status,
    )
)

apac_new_horizon_test_3_supplier_projections_coe_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_test_3_supplier_projections_coe_history_schedule",
    job=apac_new_horizon_test_3_supplier_projections_coe_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon 52-Week Plan Supply Ops COE schedules
apac_new_horizon_52_week_plan_supply_ops_coe_daily_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_52_week_plan_supply_ops_coe_daily_schedule",
        job=apac_new_horizon_52_week_plan_supply_ops_coe_daily_job,
        cron_schedule="0 14 * * *",
        execution_timezone="America/New_York",
        default_status=env_id.default_schedule_status,
    )
)

apac_new_horizon_52_week_plan_supply_ops_coe_history_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_52_week_plan_supply_ops_coe_history_schedule",
        job=apac_new_horizon_52_week_plan_supply_ops_coe_history_job,
        cron_schedule="0 */6 * * 1",
        execution_timezone="Asia/Shanghai",
        default_status=env_id.default_schedule_status,
    )
)

# Define New Horizon H D and S Review Weekly 27 1 schedules
apac_new_horizon_h_d_and_s_review_weekly_27_1_daily_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_h_d_and_s_review_weekly_27_1_daily_schedule",
        job=apac_new_horizon_h_d_and_s_review_weekly_27_1_daily_job,
        cron_schedule="0 12,15 * * *",
        execution_timezone="Asia/Shanghai",
        default_status=env_id.default_schedule_status,
    )
)

apac_new_horizon_h_d_and_s_review_weekly_27_1_history_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_h_d_and_s_review_weekly_27_1_history_schedule",
        job=apac_new_horizon_h_d_and_s_review_weekly_27_1_history_job,
        cron_schedule="0 12,17 * * *",
        execution_timezone="Asia/Shanghai",
        default_status=env_id.default_schedule_status,
    )
)

apac_new_horizon_coe_version_007_nh_export_open_po_eta_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_version_007_nh_export_open_po_eta_daily_schedule",
    job=apac_new_horizon_coe_version_007_nh_export_open_po_eta_daily_job,
    cron_schedule="0 10,17 * * *",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_coe_version_007_nh_export_open_po_eta_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_version_007_nh_export_open_po_eta_history_schedule",
    job=apac_new_horizon_coe_version_007_nh_export_open_po_eta_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon COE H_D_and_S Review Monthly Excess SF Version schedules
apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_schedule = ScheduleDefinition(
    name=(
        "apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_schedule"
    ),
    job=(
        apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_job
    ),
    cron_schedule="0 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_coe_h_d_and_s_monthly_excess_sf_version_history_schedule = ScheduleDefinition(
    name=(
        "apac_new_horizon_coe_h_d_and_s_monthly_excess_sf_version_history_schedule"
    ),
    job=(
        apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_history_job
    ),
    cron_schedule="0 12,17 * * *",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon COE 520 Allocation Recomp vs Override by Item schedules
apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_schedule = ScheduleDefinition(
    name=(
        "apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_schedule"
    ),
    job=apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_job,
    cron_schedule="0 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_coe_520_allocation_recomp_vs_override_item_history_schedule = ScheduleDefinition(
    name=(
        "apac_new_horizon_coe_520_allocation_recomp_vs_override_item_history_schedule"
    ),
    job=(
        apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_history_job
    ),
    cron_schedule="0 12,17 * * *",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)
# Define New Horizon COE Pre Exec Month Market Accessory schedules
apac_new_horizon_coe_pre_exec_month_market_accessory_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_pre_exec_month_market_accessory_daily_schedule",
    job=apac_new_horizon_coe_pre_exec_month_market_accessory_daily_job,
    cron_schedule="0 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_coe_pre_exec_month_market_accessory_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_pre_exec_month_market_accessory_history_schedule",
    job=apac_new_horizon_coe_pre_exec_month_market_accessory_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon COE Pre Exec Month Market Model schedules
apac_new_horizon_coe_pre_exec_month_market_model_daily_schedule = (
    ScheduleDefinition(
        name="apac_new_horizon_coe_pre_exec_month_market_model_daily_schedule",
        job=apac_new_horizon_coe_pre_exec_month_market_model_daily_job,
        cron_schedule="0 14 * * *",
        execution_timezone="America/New_York",
        default_status=env_id.default_schedule_status,
    )
)

apac_new_horizon_coe_pre_exec_month_market_model_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_pre_exec_month_market_model_history_schedule",
    job=apac_new_horizon_coe_pre_exec_month_market_model_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon COE Item Safety Stock by Month schedules
apac_new_horizon_coe_item_safety_stock_by_month_daily_schedule = ScheduleDefinition(
    name=(
        "apac_new_horizon_coe_item_safety_stock_by_month_upload_"
        "sf_version_daily_schedule"
    ),
    job=(
        apac_new_horizon_coe_item_safety_stock_by_month_upload_sf_version_daily_job
    ),
    cron_schedule="30 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_coe_item_safety_stock_by_month_history_schedule = ScheduleDefinition(
    name=(
        "apac_new_horizon_coe_item_safety_stock_by_month_upload_"
        "sf_version_history_schedule"
    ),
    job=(
        apac_new_horizon_coe_item_safety_stock_by_month_upload_sf_version_history_job
    ),
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_002_2_item_safety_stock_by_month_upload_daily_schedule = (
    ScheduleDefinition(
        name=(
            "apac_new_horizon_002_2_item_safety_stock_by_month_upload_"
            "daily_schedule"
        ),
        job=apac_new_horizon_002_2_item_safety_stock_by_month_upload_daily_job,
        cron_schedule="30 14 * * *",
        execution_timezone="America/New_York",
        default_status=env_id.default_schedule_status,
    )
)

apac_new_horizon_002_2_item_safety_stock_by_month_upload_history_schedule = ScheduleDefinition(
    name=(
        "apac_new_horizon_002_2_item_safety_stock_by_month_upload_"
        "history_schedule"
    ),
    job=apac_new_horizon_002_2_item_safety_stock_by_month_upload_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_001_item_file_17_1_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_001_item_file_17_1_daily_schedule",
    job=apac_new_horizon_001_item_file_17_1_daily_job,
    cron_schedule="15 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_001_item_file_17_1_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_001_item_file_17_1_history_schedule",
    job=apac_new_horizon_001_item_file_17_1_history_job,
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

# Define New Horizon COE H D and S Review Monthly SF Version schedules
apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_daily_schedule = (
    ScheduleDefinition(
        name=(
            "apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_"
            "daily_schedule"
        ),
        job=(
            apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_daily_job
        ),
        cron_schedule="0 14 * * *",
        execution_timezone="America/New_York",
        default_status=env_id.default_schedule_status,
    )
)
apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_history_schedule = ScheduleDefinition(
    name=(
        "apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_"
        "history_schedule"
    ),
    job=(apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_history_job),
    cron_schedule="0 */6 * * 1",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_coe_horizon_d2c_total_daily_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_horizon_d2c_total_daily_schedule",
    job=apac_new_horizon_coe_horizon_d2c_total_daily_job,
    cron_schedule="0 14 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

apac_new_horizon_coe_horizon_d2c_total_history_schedule = ScheduleDefinition(
    name="apac_new_horizon_coe_horizon_d2c_total_history_schedule",
    job=apac_new_horizon_coe_horizon_d2c_total_history_job,
    cron_schedule="0 */6 * * 2",
    execution_timezone="Asia/Shanghai",
    default_status=env_id.default_schedule_status,
)
# Combine everything into Definitions
defs = Definitions(
    assets=all_assets,
    jobs=[
        apac_cat_refresh_job,
        apac_cat_unified_refresh_job,
        apac_cbom_refresh_job,
        apac_cosmos_material_refresh_job,
        apac_tariff_daily_refresh_job,
        apac_tariff_forced_labor_daily_refresh_job,
        apac_tariff_forced_labor_history_refresh_job,
        apac_tariff_history_refresh_job,
        apac_supplier_mapping_refresh_job,
        apac_sub_category_refresh_job,
        apac_fpo_history_refresh_job,
        apac_all_project_tracker_refresh_job,
        apac_fpo_daily_refresh_job,
        apac_fpo_weekly_refresh_job,
        apac_po_so_refresh_job,
        apac_srm_container_refresh_job,
        apac_vave_refresh_job,
        apac_tms_tooling_list_daily_job,
        apac_lightsource_supplier_sync_job,
        apac_lightsource_item_sync_job,
        apac_lightsource_item_source_backfill_job,
        apac_lightsource_cbom_sync_job,
        apac_new_horizon_capacity_daily_job,
        apac_new_horizon_capacity_history_job,
        apac_new_horizon_lead_time_maintenance_daily_job,
        apac_new_horizon_lead_time_maintenance_history_job,
        apac_new_horizon_parts_oos_weekly_10686_daily_job,
        apac_new_horizon_parts_oos_weekly_10686_history_job,
        apac_new_horizon_321_truck_details_daily_job,
        apac_new_horizon_321_truck_details_history_job,
        apac_new_horizon_coe_org_maintenance_sf_version_daily_job,
        apac_new_horizon_coe_org_maintenance_sf_version_history_job,
        apac_new_horizon_exp_eta_etd_daily_job,
        apac_new_horizon_exp_eta_etd_history_job,
        apac_new_horizon_coe_global_inventory_projection_daily_job,
        apac_new_horizon_coe_global_inventory_projection_history_job,
        apac_new_horizon_pos_daily_job,
        apac_new_horizon_pos_history_job,
        apac_new_horizon_52_week_plan_supply_ops_coe_daily_job,
        apac_new_horizon_52_week_plan_supply_ops_coe_history_job,
        apac_new_horizon_weekly_by_market_wos_coe_daily_job,
        apac_new_horizon_weekly_by_market_wos_coe_history_job,
        apac_new_horizon_weekly_by_market_wos_coe_ddp_daily_job,
        apac_new_horizon_weekly_by_market_wos_coe_ddp_history_job,
        apac_new_horizon_coe_500_supply_plan_daily_job,
        apac_new_horizon_coe_500_supply_plan_history_job,
        apac_new_horizon_test_3_supplier_projections_coe_daily_job,
        apac_new_horizon_test_3_supplier_projections_coe_history_job,
        apac_new_horizon_h_d_and_s_review_weekly_27_1_daily_job,
        apac_new_horizon_h_d_and_s_review_weekly_27_1_history_job,
        apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_job,
        apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_history_job,
        apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_job,
        apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_history_job,
        apac_new_horizon_coe_pre_exec_month_market_accessory_daily_job,
        apac_new_horizon_coe_pre_exec_month_market_accessory_history_job,
        apac_new_horizon_coe_pre_exec_month_market_model_daily_job,
        apac_new_horizon_coe_pre_exec_month_market_model_history_job,
        apac_new_horizon_coe_item_safety_stock_by_month_upload_sf_version_daily_job,
        apac_new_horizon_coe_item_safety_stock_by_month_upload_sf_version_history_job,
        apac_new_horizon_002_2_item_safety_stock_by_month_upload_daily_job,
        apac_new_horizon_002_2_item_safety_stock_by_month_upload_history_job,
        apac_new_horizon_001_item_file_17_1_daily_job,
        apac_new_horizon_001_item_file_17_1_history_job,
        apac_new_horizon_coe_version_007_nh_export_open_po_eta_daily_job,
        apac_new_horizon_coe_version_007_nh_export_open_po_eta_history_job,
        apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_daily_job,
        apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_history_job,
        apac_new_horizon_coe_horizon_d2c_total_daily_job,
        apac_new_horizon_coe_horizon_d2c_total_history_job,
    ],
    schedules=[
        apac_cat_refresh_schedule,
        apac_cat_unified_refresh_schedule,
        apac_cbom_refresh_schedule,
        apac_cosmos_material_refresh_schedule,
        apac_tariff_daily_refresh_schedule,
        apac_tariff_forced_labor_daily_refresh_schedule,
        apac_tariff_forced_labor_history_refresh_schedule,
        apac_tariff_history_refresh_schedule,
        apac_supplier_mapping_refresh_schedule,
        apac_sub_category_refresh_schedule,
        apac_fpo_history_refresh_schedule,
        apac_all_project_tracker_schedule,
        apac_fpo_daily_refresh_schedule,
        apac_fpo_weekly_refresh_schedule,
        apac_po_so_refresh_schedule,
        apac_srm_container_refresh_schedule,
        apac_vave_refresh_schedule,
        apac_lightsource_supplier_sync_schedule,
        apac_lightsource_item_sync_schedule,
        apac_lightsource_cbom_sync_schedule,
        apac_new_horizon_capacity_daily_schedule,
        apac_new_horizon_capacity_history_schedule,
        apac_new_horizon_lead_time_maintenance_daily_schedule,
        apac_new_horizon_lead_time_maintenance_history_schedule,
        apac_new_horizon_parts_oos_weekly_10686_daily_schedule,
        apac_new_horizon_parts_oos_weekly_10686_history_schedule,
        apac_new_horizon_321_truck_details_daily_schedule,
        apac_new_horizon_321_truck_details_history_schedule,
        apac_new_horizon_coe_org_maintenance_sf_version_daily_schedule,
        apac_new_horizon_coe_org_maintenance_sf_version_history_schedule,
        apac_new_horizon_exp_eta_etd_daily_schedule,
        apac_new_horizon_exp_eta_etd_history_schedule,
        apac_new_horizon_coe_global_inventory_projection_daily_schedule,
        apac_new_horizon_coe_global_inventory_projection_history_schedule,
        apac_new_horizon_pos_daily_schedule,
        apac_new_horizon_pos_history_schedule,
        apac_new_horizon_52_week_plan_supply_ops_coe_daily_schedule,
        apac_new_horizon_52_week_plan_supply_ops_coe_history_schedule,
        apac_new_horizon_weekly_by_market_wos_coe_daily_schedule,
        apac_new_horizon_weekly_by_market_wos_coe_history_schedule,
        apac_new_horizon_weekly_by_market_wos_coe_ddp_daily_schedule,
        apac_new_horizon_weekly_by_market_wos_coe_ddp_history_schedule,
        apac_new_horizon_coe_500_supply_plan_daily_schedule,
        apac_new_horizon_coe_500_supply_plan_history_schedule,
        apac_tms_tooling_list_daily_schedule,
        apac_new_horizon_test_3_supplier_projections_coe_daily_schedule,
        apac_new_horizon_test_3_supplier_projections_coe_history_schedule,
        apac_new_horizon_h_d_and_s_review_weekly_27_1_daily_schedule,
        apac_new_horizon_h_d_and_s_review_weekly_27_1_history_schedule,
        apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_schedule,
        apac_new_horizon_coe_h_d_and_s_monthly_excess_sf_version_history_schedule,
        apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_schedule,
        apac_new_horizon_coe_520_allocation_recomp_vs_override_item_history_schedule,
        apac_new_horizon_coe_pre_exec_month_market_accessory_daily_schedule,
        apac_new_horizon_coe_pre_exec_month_market_accessory_history_schedule,
        apac_new_horizon_coe_pre_exec_month_market_model_daily_schedule,
        apac_new_horizon_coe_pre_exec_month_market_model_history_schedule,
        apac_new_horizon_coe_item_safety_stock_by_month_daily_schedule,
        apac_new_horizon_coe_item_safety_stock_by_month_history_schedule,
        apac_new_horizon_002_2_item_safety_stock_by_month_upload_daily_schedule,
        apac_new_horizon_002_2_item_safety_stock_by_month_upload_history_schedule,
        apac_new_horizon_001_item_file_17_1_daily_schedule,
        apac_new_horizon_001_item_file_17_1_history_schedule,
        apac_new_horizon_coe_version_007_nh_export_open_po_eta_daily_schedule,
        apac_new_horizon_coe_version_007_nh_export_open_po_eta_history_schedule,
        apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_daily_schedule,
        apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_history_schedule,
        apac_new_horizon_coe_horizon_d2c_total_daily_schedule,
        apac_new_horizon_coe_horizon_d2c_total_history_schedule,
    ],
    resources={
        "po_so_sftp_resource": etl.Resource(
            host="usftp.sharkninja.com",
            username=EnvVar("APAC_PO_SO_SFTP_USERNAME"),
            password=EnvVar("APAC_PO_SO_SFTP_PASSWORD"),
        ),
        "nh_capacity_sftp_resource": sftp.Resource(
            host="usftp.sharkninja.com",
            username=EnvVar("NEW_HORIZONS_SFTP_USER"),
            password=EnvVar("NEW_HORIZONS_SFTP_PASSWORD"),
        ),
        "china_srm_container_sftp_resource": etl.Resource(
            host="ftp.sharkninjachina.com",
            username=EnvVar("APAC_TOOL_BID_SFTP_USERNAME"),
            password=EnvVar("APAC_TOOL_BID_SFTP_PASSWORD"),
        ),
        "tms_sftp_resource": sftp.Resource(
            host="ftp.sharkninjachina.com",
            username=EnvVar("TMS_SFTP_USERNAME"),
            password=EnvVar("TMS_SFTP_PASSWORD"),
        ),
    },
)
