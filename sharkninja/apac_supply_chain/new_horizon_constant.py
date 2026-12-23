# pylint: disable=too-many-lines
"""New Horizon constants and config for APAC Supply Chain."""

import pathlib
from typing import Any, Final

from sharkninja.common import division

NH_CAPACITY_CONFIG_NAME: Final = "nh_capacity"
NH_EXP_ETA_ETD_CONFIG_NAME: Final = "nh_exp_eta_etd"
NH_COE_GLOBAL_INVENTORY_PROJECTION_CONFIG_NAME: Final = (
    "coe_global_inventory_projection_sf_version"
)
NH_COE_GLOBAL_INV_PROJ_SUGGESTED_POS_CONFIG_NAME: Final = (
    "coe_global_inv_proj_suggested_pos_sf_version"
)
NH_WEEKLY_BY_MARKET_WOS_COE_CONFIG_NAME: Final = "weekly_by_market_wos_coe"
NH_WEEKLY_BY_MARKET_WOS_COE_DDP_CONFIG_NAME: Final = (
    "weekly_by_market_wos_coe_ddp"
)
NH_COE_500_SUPPLY_PLAN_CONFIG_NAME: Final = "coe_500_supply_plan"
NH_COE_520_ALLOCATION_RECOMP_VS_OVERRIDE_BY_ITEM_CONFIG_NAME: Final = (
    "coe_520_allocation_recomp_vs_override_by_item"
)
NH_TEST_3_SUPPLIER_PROJECTIONS_COE_CONFIG_NAME: Final = (
    "test_3_supplier_projections_coe"
)
NH_52_WEEK_PLAN_SUPPLY_OPS_COE_CONFIG_NAME: Final = (
    "52_week_plan_supply_ops_coe"
)
NH_COE_H_D_AND_S_REVIEW_MONTHLY_EXCESS_SF_VERSION_CONFIG_NAME: Final = (
    "coe_h_d_and_s_review_monthly_excess_sf_version"
)
NH_H_D_AND_S_REVIEW_WEEKLY_27_1_CONFIG_NAME: Final = (
    "h_d_and_s_review_weekly_27_1"
)
NH_COE_PRE_EXEC_MONTH_MARKET_ACCESSORY_CONFIG_NAME: Final = (
    "COE_Pre_Exec_Month_Market_Accessory"
)
NH_COE_PRE_EXEC_MONTH_MARKET_MODEL_CONFIG_NAME: Final = (
    "COE_Pre_Exec_Month_Market_Model"
)
NH_COE_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_SF_VERSION_CONFIG_NAME: Final = (
    "coe_item_safety_stock_by_month_upload_sf_version"
)
NH_002_2_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_CONFIG_NAME: Final = (
    "nh_002_2_item_safety_stock_by_month_upload"
)
NH_COE_VERSION_007_NH_EXPORT_OPEN_PO_ETA_CONFIG_NAME: Final = (
    "COE_version_007_NH_Export_Open_PO_ETA"
)
NH_COE_H_D_AND_S_REVIEW_MONTHLY_SF_VERSION_CONFIG_NAME: Final = (
    "coe_h_d_and_s_review_monthly_sf_version"
)
NH_COE_HORIZON_D2C_TOTAL_CONFIG_NAME: Final = "COE_Horizon_D2C_Total"
NH_LEAD_TIME_MAINTENANCE_CONFIG_NAME: Final = "nh_lead_time_maintenance"
NH_PARTS_OOS_WEEKLY_10686_CONFIG_NAME: Final = "nh_parts_oos_weekly_10686"
NH_321_TRUCK_DETAILS_CONFIG_NAME: Final = "nh_321_truck_details"
NH_COE_ORG_MAINTENANCE_SF_VERSION_CONFIG_NAME: Final = (
    "coe_org_maintenance_sf_version"
)
NH_001_ITEM_FILE_17_1_CONFIG_NAME: Final = "nh_001_item_file_17_1"

NH_LEAD_TIME_MAINTENANCE_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "planning_dc_group_desc",
    "052a_pre_processing_lead_time",
    "052b_process_lead_time",
    "052c_factory_to_port",
    "052d_ocean_transit",
    "052e_port_to_dc",
    "file_name",
    "created_timestamp",
)

NH_PARTS_OOS_WEEKLY_10686_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "item_type_desc",
    "model_family_desc",
    "item_code",
    "region_desc",
    "dc_desc",
    "071_item_primary_org",
    "291_item_current_phase_code",
    "series_name",
    "009_moq_item_dc",
    "012_ord_multiple",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)

NH_321_TRUCK_DETAILS_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "model_family_desc",
    "item_code",
    "dc_desc",
    "355c_order_approval",
    "has_bpa",
    "013_item_status",
    "asl_flag",
    "351_release_status",
    "291_item_current_phase_code",
    "sub_category_desc",
    "item_type_desc",
    "vendor_desc",
    "352m_manager_approval_needed",
    "352r_manager_approval_reason",
    "355n_is_wk1_to_wk5",
    "365b_weeks_from_order",
    "355d_order_approval_by",
    "355e_approve_time",
    "355g_manager_approval_by",
    "367_revised_dc",
    "367m_mapped_dc",
    "367a_revised_dc_override",
    "459a_channel_information",
    "009a_shipping_moq_item_dc",
    "342_rec_truck_qty",
    "343_truck_qty_ovr",
    "344_truck_qty_final",
    "344q_moq_vs_truck_qty_final",
    "365a_ord_date",
    "365b_requested_delivery_date",
    "365a_initial_indc_date",
    "457a_nh_pr_number",
    "458a_line_no",
    "447_requisitioning_bu",
    "419_final_customer_po_no",
    "437_inspection_required",
    "438_inspection_date",
    "454a_uom",
    "455a_npd_legacy",
    "444_shipping_method",
    "445_shipment_priority",
    "500e_certificate_status",
    "439_comments",
    "442_so_requested_date",
    "443_so_request_end_date",
    "500t_tracking_number",
    "009_moq_item_dc",
    "file_name",
    "created_timestamp",
)

NH_COE_ORG_MAINTENANCE_SF_VERSION_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "dc_code",
    "type_desc",
    "legal_entity_desc",
    "083d_org_sfo_warehouse",
    "083aro_org_planning_dc",
    "083bro_org_planning_dc_group",
    "083cro_org_region",
    "file_name",
    "created_timestamp",
)

NH_001_ITEM_FILE_17_1_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "item_type_desc",
    "item_code",
    "dc_desc",
    "model_family_desc",
    "946_export_to_apac",
    "buy_flag_desc",
    "vendor_desc",
    "291_item_current_phase_code",
    "sub_category_desc",
    "na_planner_desc",
    "abc_desc",
    "010a_item_dc_alloc_priority",
    "010_item_paper_trans_flag",
    "011_item_case_pack",
    "category_desc",
    "model_family_group_desc",
    "brand_desc",
    "028_item_buy_flag_ovr",
    "009_moq_item_dc",
    "012_ord_multiple",
    "009a_shipping_moq_item_dc",
    "012a_shipping_ord_multiple",
    "009c_moq_ovr_flag",
    "013_item_status",
    "355_local_flag",
    "355b_local_flag_ovr",
    "355f_local_flag_final",
    "has_bpa_edit",
    "465_keep_forecast_ovr",
    "466_ir_adj_clear_flag",
    "033_ss_choice",
    "099_plan_svc_lvl",
    "031_plan_wos",
    "201_ss_ovr",
    "034_home_shopping_flag",
    "033a_min_inv",
    "033b_max_inv",
    "026_next_avail_order_date",
    "027a_prod_start_date",
    "027b_prod_end_date",
    "026a_fcst_start_date",
    "026b_fcst_end_date",
    "034_demand_loss_recov_rate",
    "047_copy_proposed_event_original_flag",
    "032_std_lead_time_nominal",
    "032a_pre_processing_lead_time",
    "032b_process_lead_time",
    "050_total_transit_time",
    "050a_factory_to_port",
    "050_ocean_transit",
    "050b_port_to_dc",
    "032b_post_process_lead_time",
    "017_item_planner",
    "014_item_gtin",
    "055a_kit_flag_export",
    "015_item_ean_code",
    "019_item_upc",
    "018_erp_item_number",
    "069_item_type",
    "021_shelf_life_d",
    "292_item_channel",
    "293_item_inventory_type",
    "050_transit_time_overwrite",
    "030_max_dos",
    "068_item_club_sku",
    "080a_netting_backward_wks",
    "080b_netting_forward_wks",
    "070_item_fcst_status",
    "071_item_primary_org",
    "072_item_box_group",
    "073_item_base_sell_price",
    "074_item_market_sku",
    "075_item_container_units_20gp",
    "076_item_container_units_40gp",
    "077_item_container_units_40hc",
    "078_item_container_units_45gp",
    "file_name",
    "created_timestamp",
)

NH_COE_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_SF_VERSION_OUTPUT_COLUMNS: Final[
    tuple[str, ...]
] = (
    "item_code",
    "dc_desc",
    "series_name",
    "file_name",
    "attribute",
    "value",
    "created_timestamp",
)

# Final output columns per New Horizon file.
# Populate these lists with the exact columns to retain in the processed CSV.
# When empty, the processed step keeps all cleaned columns.
NH_CAPACITY_OUTPUT_COLUMNS: Final[tuple[str, ...]] = ()
NH_EXP_ETA_ETD_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "po_planned_id",
    "supplier_id",
    "item_no",
    "dest_whs",
    "planned_ship_date",
    "planned_recv_date",
    "planned_ord_qty",
    "item_channel",
    "dc_code",
    "brand",
    "category",
    "sub_category",
    "model_family",
    "life_cycle",
    "item_type",
    "customer_code",
    "customer_name",
    "tracking_number",
    "file_name",
    "created_timestamp",
)
NH_COE_GLOBAL_INVENTORY_PROJECTION_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "item_type_desc",
    "supply_chain_designation_desc",
    "item_code",
    "item_desc",
    "model_family_desc",
    "brand_desc",
    "category_desc",
    "sub_category_desc",
    "dc_desc",
    "series_name",
    "allocation_type_desc",
    "009_moq_item_dc",
    "035_vendor_cost",
    "071_item_primary_org",
    "region_code",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)
NH_COE_GLOBAL_INV_PROJ_SUGGESTED_POS_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "item_code",
    "dc_desc",
    "series_name",
    "na_planner_desc",
    "017_item_planner",
    "allocation_in_bpa_desc",
    "category_desc",
    "customer_or_supplier_desc",
    "161_apac_planner",
    "055a_kit_flag_export",
    "sub_category_desc",
    "model_family_desc",
    "item_type_desc",
    "region_desc",
    "item_desc",
    "supply_chain_designation_desc",
    "file_name",
    "created_timestamp",
    "attribute",
    "value",
)
NH_WEEKLY_BY_MARKET_WOS_COE_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "sub_category_desc",
    "item_type_desc",
    "model_family_desc",
    "item_code",
    "series_name",
    "brand_desc",
    "region_desc",
    "291_item_current_phase_code",
    "file_name",
    "created_timestamp",
    "attribute",
    "value",
)
NH_WEEKLY_BY_MARKET_WOS_COE_DDP_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "sub_category_desc",
    "brand_desc",
    "item_type_desc",
    "model_family_desc",
    "item_code",
    "series_name",
    "region_desc",
    "071_item_primary_org",
    "291_item_current_phase_code",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)
NH_COE_500_SUPPLY_PLAN_OUTPUT_COLUMNS: Final[tuple[str, ...]] = ()
NH_COE_520_ALLOCATION_RECOMP_VS_OVERRIDE_BY_ITEM_OUTPUT_COLUMNS: Final[
    tuple[str, ...]
] = (
    "brand_desc",
    "category_desc",
    "sub_category_desc",
    "model_family_desc",
    "region_desc",
    "customer",
    "allocation",
    "customer_or_supplier_desc",
    "allocation_type_desc",
    "item_code",
    "series_name",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)
NH_TEST_3_SUPPLIER_PROJECTIONS_COE_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "item_code",
    "dc_desc",
    "series_name",
    "033_alloc_priority",
    "allocation_in_bpa_desc",
    "category_desc",
    "customer_or_supplier_desc",
    "161_apac_planner",
    "055a_kit_flag_export",
    "sub_category_desc",
    "model_family_desc",
    "item_type_desc",
    "region_desc",
    "item_desc",
    "supply_chain_designation_desc",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)
NH_52_WEEK_PLAN_SUPPLY_OPS_COE_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "item_type_desc",
    "category_desc",
    "sub_category_desc",
    "model_family_desc",
    "item_code",
    "071_item_primary_org",
    "dc_desc",
    "region_desc",
    "na_planner_desc",
    "017_item_planner",
    "160_alloc_type",
    "889c_alloc_phase",
    "883c3_allocation_condition",
    "887c_pr_project_code",
    "888c_alloc_supplier_desc",
    "888c1_alloc_supplier_ovr",
    "864c_pr_requested_delivery_date",
    "883c_alloc_planning_etd",
    "883c1_alloc_planning_etd_ovr",
    "883c2_req_date_vs_planning_etd",
    "009_moq_item_dc",
    "009a_shipping_moq_item_dc",
    "867c_pr_line_qty",
    "884c_alloc_production_qty",
    "884c1_alloc_production_qty_ovr",
    "881c_customer_name",
    "890c_customer_code",
    "500a52_tracking_number",
    "899c_pr_alloc_issue",
    "900c_active_di_condition",
    "902b_source_from",
    "file_name",
    "created_timestamp",
)
NH_COE_H_D_AND_S_REVIEW_MONTHLY_EXCESS_SF_VERSION_OUTPUT_COLUMNS: Final[
    tuple[str, ...]
] = (
    "item_type_desc",
    "supply_chain_designation_desc",
    "region_code",
    "brand_desc",
    "category_desc",
    "sub_category_desc",
    "model_family_desc",
    "item_code",
    "series_name",
    "055_kit_flag",
    "009_moq_item_dc",
    "035_vendor_cost",
    "291_item_current_phase_code",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)
NH_H_D_AND_S_REVIEW_WEEKLY_27_1_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "item_type_desc",
    "sub_category_desc",
    "model_family_desc",
    "item_code",
    "dc_desc",
    "291_item_current_phase_code",
    "301_wk6_cap_issue",
    "417_first_ord_week",
    "demand_in_bpa_desc",
    "series_name",
    "011_item_case_pack",
    "region_desc",
    "customer_account_desc",
    "planning_dc_group_desc",
    "026_next_avail_order_date",
    "027a_prod_start_date",
    "027b_prod_end_date",
    "028_item_buy_flag_ovr",
    "034_demand_loss_recov_rate",
    "user_notes",
    "031_plan_wos_ro",
    "033a_min_inv",
    "033b_max_inv",
    "071_item_primary_org",
    "050a_total_transit_wk",
    "055_kit_flag",
    "301_rec_ord_jit",
    "302_rec_ord_qty",
    "351_order_approve",
    "355_local_flag",
    "355b_local_flag_ovr",
    "355f_local_flag_final",
    "946_export_to_apac",
    "465_keep_forecast_ovr",
    "466_ir_adj_clear_flag",
    "009_moq_item_dc",
    "012_ord_multiple",
    "055a_kit_flag_export",
    "050_total_transit_time",
    "032_std_lead_time",
    "050c_paper_transfer",
    "047_copy_proposed_event_original_flag",
    "049_po_dynamic_replan",
    "033_ss_choice",
    "640_po_ppo_overlap",
    "509_published_from_sc4",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)
NH_COE_PRE_EXEC_MONTH_MARKET_ACCESSORY_OUTPUT_COLUMNS: Final[
    tuple[str, ...]
] = (
    "category_desc",
    "sub_category_desc",
    "model_family_desc",
    "item_code",
    "fob_region_desc",
    "series_name",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)

NH_COE_PRE_EXEC_MONTH_MARKET_MODEL_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "category_desc",
    "sub_category_desc",
    "model_family_desc",
    "fob_region_desc",
    "series_name",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)

NH_COE_VERSION_007_NH_EXPORT_OPEN_PO_ETA_OUTPUT_COLUMNS: Final[
    tuple[str, ...]
] = (
    "model_family_desc",
    "sub_category_desc",
    "category_desc",
    "brand_desc",
    "item_type_desc",
    "item_code",
    "771_final_org_code",
    "772_final_eta_date",
    "773_to2_to1_po",
    "774_inv_comment",
    "775_final_source",
    "776_customer_supplier_conf_no",
    "777_forecast_status",
    "778_supply_chain_designation",
    "779_club_sku",
    "780_cost_source",
    "781_incoming_units",
    "782_outgoing_units",
    "783_incoming_amt",
    "784_outgoing_amt",
    "794_ship_no",
    "795_ship_qty",
    "785_etd_date",
    "786_loading_time",
    "796_oracle_status",
    "787_original_eta_date",
    "788_original_org_code",
    "789_original_source",
    "790_raw_data_source",
    "791_destination_type_code",
    "792_channel_information",
    "793_line_number",
    "file_name",
    "created_timestamp",
)
NH_COE_H_D_AND_S_REVIEW_MONTHLY_SF_VERSION_OUTPUT_COLUMNS: Final[
    tuple[str, ...]
] = (
    "item_type_desc",
    "291_item_current_phase_code",
    "item_code",
    "item_desc",
    "model_family_desc",
    "brand_desc",
    "category_desc",
    "sub_category_desc",
    "dc_desc",
    "series_name",
    "customer_account_desc",
    "allocation_type_desc",
    "055_kit_flag",
    "047_copy_proposed_event_original_flag",
    "009_moq_item_dc",
    "035_vendor_cost",
    "071_item_primary_org",
    "region_code",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)
NH_COE_HORIZON_D2C_TOTAL_OUTPUT_COLUMNS: Final[tuple[str, ...]] = (
    "item_type_desc",
    "model_family_desc",
    "item_code",
    "dc_desc",
    "item_desc",
    "supply_chain_designation_desc",
    "series_name",
    "h356_d2c_parent_model_code",
    "attribute",
    "value",
    "file_name",
    "created_timestamp",
)
# New Horizons Capacity Export (SFTP -> S3 -> Snowflake)
NH_CAPACITY_SFTP_BASE_REMOTE_DIR: Final = pathlib.Path(
    "/NewHorizons/NewHorizons/Export_from_NH/capacity_export"
)
NH_CAPACITY_DOMAIN_NAME: Final = division.DomainName(
    "apac_supply_chain_nh_capacity"
)
NH_CAPACITY_TABLE_PREFIX: Final = "nh_capacity"
NH_CAPACITY_SFTP_FOLDER: Final = (
    "/NewHorizons/NewHorizons/Export_from_NH/capacity_export"
)
NH_CAPACITY_S3_BASE_PATH: Final = "apac_supply_chain/nh_capacity"
NH_CAPACITY_RAW_S3_BASE_PATH: Final = "apac_supply_chain/nh_capacity/raw"
NH_CAPACITY_TABLE_NAME: Final = "nh_capacity_daily"
NH_CAPACITY_STAGE_NAME: Final = "nh_capacity_stage"
NH_CAPACITY_PROCESS_LATEST_ONLY: Final = False
NH_CAPACITY_SFTP_KEEPALIVE_INTERVAL: Final = 30
NH_CAPACITY_SFTP_TIMEOUT: Final = 300
NH_CAPACITY_DOWNLOAD_CHUNK_SIZE: Final = 1024 * 1024  # 1MB
NH_CAPACITY_DOWNLOAD_MAX_RETRIES: Final = 5
NH_CAPACITY_DAILY_S3_BASE_PATH: Final = "apac_supply_chain/nh_capacity/daily"
NH_CAPACITY_DAILY_RAW_S3_BASE_PATH: Final = (
    "apac_supply_chain/nh_capacity/daily/raw"
)
NH_CAPACITY_DAILY_STAGE_NAME: Final = "nh_capacity_daily_stage"
NH_CAPACITY_HISTORY_S3_BASE_PATH: Final = (
    "apac_supply_chain/nh_capacity/history"
)
NH_CAPACITY_HISTORY_RAW_S3_BASE_PATH: Final = (
    "apac_supply_chain/nh_capacity/history/raw"
)
NH_CAPACITY_HISTORY_STAGE_NAME: Final = "nh_capacity_history_stage"
NH_CAPACITY_HISTORY_TABLE_NAME: Final = "nh_capacity_history"

# Generic SFTP -> S3 -> Snowflake ingestion configurations.
# Add new SFTP sources here without changing framework code.
# Config keys:
#   config_name            - Unique identifier used in logs
#   sftp_folder            - Remote SFTP folder path to list files from
#   daily_s3_base_path     - S3 prefix for processed daily CSVs
#   daily_raw_s3_base_path - S3 prefix for raw (gzipped) daily files
#   daily_stage_name       - Snowflake external stage name for daily
#   history_s3_base_path   - S3 prefix for processed history CSVs
#   history_raw_s3_base_path - S3 prefix for raw history files
#   history_stage_name     - Snowflake external stage name for history
#   table_name_prefix      - Uppercase prefix for Snowflake table names
#   enable                 - bool; master toggle for this config
#   file_enable_flags      - dict[str, bool]; per-file-group toggle by filename token
#   full_refresh           - bool; True=pull all SFTP files, recreate tables, full reload
#                                  False=incremental only (pull new files, process new, load new)
#   sftp_keepalive_interval - seconds between SFTP keepalive packets
#   sftp_timeout           - SFTP channel socket timeout in seconds
#   download_chunk_size    - bytes per read chunk during SFTP download
#   download_max_retries   - max retry attempts per file download
#   unpivot_enabled        - bool; True=unpivot date columns, False=keep wide format
#   csv_on_bad_lines       - optional pandas CSV bad-line behavior: "error", "warn", or "skip"
#   input_csv_delimiter    - optional input delimiter: comma/csv, tab/tsv, pipe, semicolon, or auto
#   snowflake_statement_timeout_seconds - max seconds per Snowflake statement
#   history_dedupe_scope   - "year" (default) or "all" for history incremental checks
#   history_start_date     - optional YYYY-MM-DD lower bound for history SFTP pulls
#                            (blank/None means no lower bound)
#   history_and_incremental_allowed_weekdays
#                          - optional allowlist of weekdays for file eligibility,
#                            where Monday=0 ... Sunday=6 (ex: [0] for Monday only)

# File-level config constants
_DEFAULT_ENABLE: Final = True
_DEFAULT_SFTP_KEEPALIVE_INTERVAL: Final = 30
_DEFAULT_SFTP_TIMEOUT: Final = 300
_DEFAULT_DOWNLOAD_CHUNK_SIZE: Final = 1048576
_DEFAULT_DOWNLOAD_MAX_RETRIES: Final = 5
_DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS: Final = 1800
_DEFAULT_HISTORY_DEDUPE_SCOPE: Final = "year"

SFTP_INGESTION_CONFIGS: Final[list[dict[str, Any]]] = [
    # -------------------------------------------------------------------------
    # NH Capacity
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "nh_capacity",
        "sftp_folder": "/NewHorizons/NewHorizons/Export_from_NH/capacity_export",
        "daily_s3_base_path": "apac_supply_chain/nh_capacity/daily",
        "daily_raw_s3_base_path": "apac_supply_chain/nh_capacity/daily/raw",
        "daily_stage_name": "nh_capacity_daily_stage",
        "history_s3_base_path": "apac_supply_chain/nh_capacity/history",
        "history_raw_s3_base_path": "apac_supply_chain/nh_capacity/history/raw",
        "history_stage_name": "nh_capacity_history_stage",
        "table_name_prefix": "NH_CAPACITY",
        "selected_output_columns": NH_CAPACITY_OUTPUT_COLUMNS,
        "unpivot_enabled": True,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
    },
    # -------------------------------------------------------------------------
    # NH ETA/ETD
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "nh_exp_eta_etd",
        "sftp_folder": "/NewHorizons/NewHorizons/Export_from_NH/nh_exp_eta_etd",
        "daily_s3_base_path": "apac_supply_chain/nh_exp_eta_etd/daily",
        "daily_raw_s3_base_path": "apac_supply_chain/nh_exp_eta_etd/daily/raw",
        "daily_stage_name": "nh_exp_eta_etd_daily_stage",
        "history_s3_base_path": "apac_supply_chain/13_week_plan/history",
        "history_raw_s3_base_path": "apac_supply_chain/13_week_plan/history/raw",
        "history_stage_name": "nh_exp_eta_etd_history_stage",
        "table_name_prefix": "NH_EXP_ETA_ETD",
        "selected_output_columns": NH_EXP_ETA_ETD_OUTPUT_COLUMNS,
        "fill_missing_selected_output_columns": True,
        "unpivot_enabled": False,
        "full_refresh": False,
        "csv_on_bad_lines": "warn",
        # Support mixed comma/tab source files.
        "input_csv_delimiter": "auto",
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
    },
    # -------------------------------------------------------------------------
    # 52-Week Plan Supply Ops COE
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "52_week_plan_supply_ops_coe",
        "sftp_folder": "/NewHorizons/NewHorizons/Export_from_NH/52_week_plan_supply_ops_coe",
        "daily_s3_base_path": "apac_supply_chain/52_week_plan_supply_ops_coe/daily",
        "daily_raw_s3_base_path": "apac_supply_chain/52_week_plan_supply_ops_coe/daily/raw",
        "daily_stage_name": "nh_52_week_plan_supply_ops_coe_daily_stage",
        "history_s3_base_path": "apac_supply_chain/52_week_plan_supply_ops_coe/history",
        "history_raw_s3_base_path": "apac_supply_chain/52_week_plan_supply_ops_coe/history/raw",
        "history_stage_name": "nh_52_week_plan_supply_ops_coe_history_stage",
        "table_name_prefix": "NH_52_WEEK_PLAN_SUPPLY_OPS_COE",
        "selected_output_columns": NH_52_WEEK_PLAN_SUPPLY_OPS_COE_OUTPUT_COLUMNS,
        "unpivot_enabled": False,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
    },
    # -------------------------------------------------------------------------
    # COE Global Inventory Projection SF Version
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "coe_global_inventory_projection_sf_version",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH"
            "/coe_global_inventory_projection_sf_version"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_global_inventory_projection_sf_version/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/coe_global_inventory_projection_sf_version/daily/raw"
        ),
        "daily_stage_name": (
            "nh_coe_global_inventory_projection_sf_version_daily_stage"
        ),
        "history_s3_base_path": (
            "apac_supply_chain/coe_global_inventory_projection_sf_version/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/coe_global_inventory_projection_sf_version/history/raw"
        ),
        "history_stage_name": (
            "nh_coe_global_inventory_projection_sf_version_history_stage"
        ),
        "table_name_prefix": "NH_COE_GLOBAL_INVENTORY_PROJECTION_SF_VERSION",
        "selected_output_columns": NH_COE_GLOBAL_INVENTORY_PROJECTION_OUTPUT_COLUMNS,
        "unpivot_enabled": True,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "2026-06-11",
    },
    # -------------------------------------------------------------------------
    # Test 3 Supplier Projections COE
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "test_3_supplier_projections_coe",
        # Large source file tuning: same profile as POS workflow.
        "sftp_timeout": 1200,
        "download_chunk_size": 262144,
        "download_max_retries": 8,
        "min_file_age_seconds": 1800,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH"
            "/Test_3_Supplier_Projections_COE"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/test_3_supplier_projections_coe/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/test_3_supplier_projections_coe/daily/raw"
        ),
        "daily_stage_name": "nh_test_3_supplier_projections_coe_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/test_3_supplier_projections_coe/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/test_3_supplier_projections_coe/history/raw"
        ),
        "history_stage_name": "nh_test_3_supplier_projections_coe_history_stage",
        "table_name_prefix": "NH_TEST_3_SUPPLIER_PROJECTIONS_COE",
        "selected_output_columns": (
            NH_TEST_3_SUPPLIER_PROJECTIONS_COE_OUTPUT_COLUMNS
        ),
        "fill_missing_selected_output_columns": True,
        "full_refresh": False,
        "unpivot_enabled": True,
        "unpivot_target_rows_per_batch": 400000,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "2026-05-18",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # COE 500 Supply Plan
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "coe_500_supply_plan",
        # Large source file tuning: same profile as POS workflow.
        "sftp_timeout": 1200,
        "download_chunk_size": 262144,
        "download_max_retries": 8,
        "min_file_age_seconds": 1800,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH" "/COE_500_Supply_Plan"
        ),
        "daily_s3_base_path": "apac_supply_chain/coe_500_supply_plan/daily",
        "daily_raw_s3_base_path": (
            "apac_supply_chain/coe_500_supply_plan/daily/raw"
        ),
        "daily_stage_name": "nh_coe_500_supply_plan_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/coe_500_supply_plan/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/coe_500_supply_plan/history/raw"
        ),
        "history_stage_name": "nh_coe_500_supply_plan_history_stage",
        "table_name_prefix": "NH_COE_500_SUPPLY_PLAN",
        "selected_output_columns": NH_COE_500_SUPPLY_PLAN_OUTPUT_COLUMNS,
        "fill_missing_selected_output_columns": True,
        "full_refresh": False,
        "unpivot_enabled": True,
        "unpivot_target_rows_per_batch": 400000,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
    },
    # -------------------------------------------------------------------------
    # COE 520 Allocation Recomp vs Override by Item
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "coe_520_allocation_recomp_vs_override_by_item",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH"
            "/COE_520_Allocation_Recomp_vs_Override_by_Item"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_520_allocation_recomp_vs_override_by_item/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/coe_520_allocation_recomp_vs_override_by_item/daily/raw"
        ),
        "daily_stage_name": (
            "nh_coe_520_allocation_recomp_vs_override_by_item_daily_stage"
        ),
        "history_s3_base_path": (
            "apac_supply_chain/coe_520_allocation_recomp_vs_override_by_item/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/coe_520_allocation_recomp_vs_override_by_item/history/raw"
        ),
        "history_stage_name": (
            "nh_coe_520_allocation_recomp_vs_override_by_item_history_stage"
        ),
        "table_name_prefix": "NH_COE_520_ALLOCATION_RECOMP_VS_OVERRIDE_BY_ITEM",
        "selected_output_columns": (
            NH_COE_520_ALLOCATION_RECOMP_VS_OVERRIDE_BY_ITEM_OUTPUT_COLUMNS
        ),
        "full_refresh": True,
        "unpivot_enabled": True,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # COE Global Inventory Projection Suggested POS SF Version
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "coe_global_inv_proj_suggested_pos_sf_version",
        # Large source file tuning: smaller read chunks + longer timeout + more retries.
        "sftp_timeout": 1200,
        "download_chunk_size": 262144,
        "download_max_retries": 8,
        # Avoid picking up files that may still be in-progress on source SFTP.
        "min_file_age_seconds": 1800,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH"
            "/coe_global_inv_proj_suggested_pos_sf_version"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_global_inv_proj_suggested_pos_sf_version/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/coe_global_inv_proj_suggested_pos_sf_version/daily/raw"
        ),
        "daily_stage_name": (
            "nh_coe_global_inv_proj_suggested_pos_sf_version_daily_stage"
        ),
        "history_s3_base_path": (
            "apac_supply_chain/coe_global_inv_proj_suggested_pos_sf_version/history_data"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/coe_global_inv_proj_suggested_pos_sf_version/history_data/raw"
        ),
        "history_stage_name": (
            "nh_coe_global_inv_proj_suggested_pos_sf_version_history_stage"
        ),
        "table_name_prefix": "NH_COE_GLOBAL_INV_PROJ_SUGGESTED_POS_SF_VERSION",
        "selected_output_columns": NH_COE_GLOBAL_INV_PROJ_SUGGESTED_POS_OUTPUT_COLUMNS,
        "full_refresh": False,
        "unpivot_enabled": True,
        "unpivot_target_rows_per_batch": 400000,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "2026-06-11",
    },
    # -------------------------------------------------------------------------
    # Weekly by Market WOS COE
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "weekly_by_market_wos_coe",
        # Large source file tuning: same profile as POS workflow.
        "sftp_timeout": 1200,
        "download_chunk_size": 262144,
        "download_max_retries": 8,
        "min_file_age_seconds": 1800,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH"
            "/weekly_by_market_wos_coe"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/weekly_by_market_wos_coe/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/weekly_by_market_wos_coe/daily/raw"
        ),
        "daily_stage_name": "nh_weekly_by_market_wos_coe_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/weekly_by_market_wos_coe/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/weekly_by_market_wos_coe/history/raw"
        ),
        "history_stage_name": "nh_weekly_by_market_wos_coe_history_stage",
        "table_name_prefix": "NH_WEEKLY_BY_MARKET_WOS_COE",
        "selected_output_columns": NH_WEEKLY_BY_MARKET_WOS_COE_OUTPUT_COLUMNS,
        "full_refresh": False,
        "unpivot_enabled": True,
        "unpivot_target_rows_per_batch": 400000,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # H D and S Review Weekly 27 1
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "h_d_and_s_review_weekly_27_1",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH"
            "/H_D_and_S_Review_Weekly_27_1"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/h_d_and_s_review_weekly_27_1/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/h_d_and_s_review_weekly_27_1/daily/raw"
        ),
        "daily_stage_name": "nh_h_d_and_s_review_weekly_27_1_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/h_d_and_s_review_weekly/history_data"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/h_d_and_s_review_weekly/history_data/raw"
        ),
        "history_stage_name": "nh_h_d_and_s_review_weekly_27_1_history_stage",
        "table_name_prefix": "NH_H_D_AND_S_REVIEW_WEEKLY_27_1",
        "selected_output_columns": NH_H_D_AND_S_REVIEW_WEEKLY_27_1_OUTPUT_COLUMNS,
        "fill_missing_selected_output_columns": True,
        "full_refresh": False,
        "unpivot_enabled": True,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # COE H D and S Review Monthly Excess SF Version
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "coe_h_d_and_s_review_monthly_excess_sf_version",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH"
            "/coe_h_d_and_s_review_monthly_excess_sf_version"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_h_d_and_s_review_monthly_excess_sf_version/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/coe_h_d_and_s_review_monthly_excess_sf_version/daily/raw"
        ),
        "daily_stage_name": (
            "nh_coe_h_d_and_s_review_monthly_excess_sf_version_daily_stage"
        ),
        "history_s3_base_path": (
            "apac_supply_chain/coe_h_d_and_s_review_monthly_excess_sf_version/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/coe_h_d_and_s_review_monthly_excess_sf_version/history/raw"
        ),
        "history_stage_name": (
            "nh_coe_h_d_and_s_review_monthly_excess_sf_version_history_stage"
        ),
        "table_name_prefix": "NH_COE_H_D_AND_S_REVIEW_MONTHLY_EXCESS_SF_VERSION",
        "selected_output_columns": (
            NH_COE_H_D_AND_S_REVIEW_MONTHLY_EXCESS_SF_VERSION_OUTPUT_COLUMNS
        ),
        "unpivot_enabled": True,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "2026-05-18",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # Weekly by Market WOS COE DDP
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "weekly_by_market_wos_coe_ddp",
        # Large source file tuning: same profile as POS workflow.
        "sftp_timeout": 1200,
        "download_chunk_size": 262144,
        "download_max_retries": 8,
        "min_file_age_seconds": 1800,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH"
            "/weekly_by_market_wos_coe_ddp"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/weekly_by_market_wos_coe_ddp/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/weekly_by_market_wos_coe_ddp/daily/raw"
        ),
        "daily_stage_name": "nh_weekly_by_market_wos_coe_ddp_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/weekly_by_market_wos_coe_ddp/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/weekly_by_market_wos_coe_ddp/history/raw"
        ),
        "history_stage_name": "nh_weekly_by_market_wos_coe_ddp_history_stage",
        "table_name_prefix": "NH_WEEKLY_BY_MARKET_WOS_COE_DDP",
        "selected_output_columns": NH_WEEKLY_BY_MARKET_WOS_COE_DDP_OUTPUT_COLUMNS,
        "fill_missing_selected_output_columns": True,
        "full_refresh": False,
        "unpivot_enabled": True,
        "unpivot_target_rows_per_batch": 400000,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "snowflake_statement_timeout_seconds": _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS,
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "2026-06-29",
    },
    # -------------------------------------------------------------------------
    # COE_Pre_Exec_Month_Market_Accessory
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "COE_Pre_Exec_Month_Market_Accessory",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/"
            "COE_Pre_Exec_Month_Market_Accessory"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_pre_exec_month_market_accessory/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/coe_pre_exec_month_market_accessory/daily/raw"
        ),
        "daily_stage_name": (
            "nh_coe_pre_exec_month_market_accessory_daily_stage"
        ),
        "history_s3_base_path": (
            "apac_supply_chain/coe_pre_exec_month_market_accessory/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/coe_pre_exec_month_market_accessory/history/raw"
        ),
        "history_stage_name": (
            "nh_coe_pre_exec_month_market_accessory_history_stage"
        ),
        "table_name_prefix": "NH_COE_PRE_EXEC_MONTH_MARKET_ACCESSORY",
        "selected_output_columns": (
            NH_COE_PRE_EXEC_MONTH_MARKET_ACCESSORY_OUTPUT_COLUMNS
        ),
        "unpivot_enabled": True,
        "full_refresh": True,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # COE_Pre_Exec_Month_Market_Model
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "COE_Pre_Exec_Month_Market_Model",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/"
            "COE_Pre_Exec_Month_Market_Model"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_pre_exec_month_market_model/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/coe_pre_exec_month_market_model/daily/raw"
        ),
        "daily_stage_name": "nh_coe_pre_exec_month_market_model_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/coe_pre_exec_month_market_model/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/coe_pre_exec_month_market_model/history/raw"
        ),
        "history_stage_name": "nh_coe_pre_exec_month_market_model_history_stage",
        "table_name_prefix": "NH_COE_PRE_EXEC_MONTH_MARKET_MODEL",
        "selected_output_columns": (
            NH_COE_PRE_EXEC_MONTH_MARKET_MODEL_OUTPUT_COLUMNS
        ),
        "unpivot_enabled": True,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # COE Item Safety Stock by Month Upload SF Version
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "coe_item_safety_stock_by_month_upload_sf_version",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/"
            "coe_item_safety_stock_by_month_upload_sf_version"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/"
            "coe_item_safety_stock_by_month_upload_sf_version/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/"
            "coe_item_safety_stock_by_month_upload_sf_version/daily/raw"
        ),
        "daily_stage_name": (
            "nh_coe_item_safety_stock_by_month_upload_sf_version_daily_stage"
        ),
        "history_s3_base_path": (
            "apac_supply_chain/"
            "coe_item_safety_stock_by_month_upload_sf_version/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/"
            "coe_item_safety_stock_by_month_upload_sf_version/history/raw"
        ),
        "history_stage_name": (
            "nh_coe_item_safety_stock_by_month_upload_sf_version_history_stage"
        ),
        "table_name_prefix": (
            "NH_COE_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_SF_VERSION"
        ),
        "selected_output_columns": (
            NH_COE_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_SF_VERSION_OUTPUT_COLUMNS
        ),
        "unpivot_enabled": True,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # 002_2 Item Safety Stock by Month Upload
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": (
            NH_002_2_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_CONFIG_NAME
        ),
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/"
            "002_2_Item_Safety_Stock_by_Month_Upload_4931_1"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/item_safety_stock_by_month_upload_002_2/"
            "daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/item_safety_stock_by_month_upload_002_2/"
            "daily/raw"
        ),
        "daily_stage_name": (
            "nh_002_2_item_safety_stock_by_month_upload_daily_stage"
        ),
        "history_s3_base_path": (
            "apac_supply_chain/item_safety_stock_by_month_upload_002_2/"
            "history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/item_safety_stock_by_month_upload_002_2/"
            "history/raw"
        ),
        "history_stage_name": (
            "nh_002_2_item_safety_stock_by_month_upload_history_stage"
        ),
        "table_name_prefix": "NH_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD",
        "selected_output_columns": (),
        "unpivot_enabled": True,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # 001 Item File 17-1
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": NH_001_ITEM_FILE_17_1_CONFIG_NAME,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/" "001_Item_File_17_1"
        ),
        "daily_s3_base_path": "apac_supply_chain/item_file_001_17_1/daily",
        "daily_raw_s3_base_path": (
            "apac_supply_chain/item_file_001_17_1/daily/raw"
        ),
        "daily_stage_name": "nh_001_item_file_17_1_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/item_file_001_17_1/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/item_file_001_17_1/history/raw"
        ),
        "history_stage_name": "nh_001_item_file_17_1_history_stage",
        "table_name_prefix": "NH_ITEM_FILE_17_1",
        "selected_output_columns": NH_001_ITEM_FILE_17_1_OUTPUT_COLUMNS,
        "unpivot_enabled": False,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # COE Version 007 NH Export Open PO ETA
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "COE_version_007_NH_Export_Open_PO_ETA",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/"
            "COE_version_007_NH_Export_Open_PO_ETA"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_version_007_nh_export_open_po_eta/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/"
            "coe_version_007_nh_export_open_po_eta/daily/raw"
        ),
        "daily_stage_name": (
            "nh_coe_version_007_nh_export_open_po_eta_daily_stage"
        ),
        "history_s3_base_path": (
            "apac_supply_chain/coe_version_007_nh_export_open_po_eta/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/"
            "coe_version_007_nh_export_open_po_eta/history/raw"
        ),
        "history_stage_name": (
            "nh_coe_version_007_nh_export_open_po_eta_history_stage"
        ),
        "table_name_prefix": "NH_COE_VERSION_007_NH_EXPORT_OPEN_PO_ETA",
        "selected_output_columns": (
            NH_COE_VERSION_007_NH_EXPORT_OPEN_PO_ETA_OUTPUT_COLUMNS
        ),
        "unpivot_enabled": False,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # COE H D and S Review Monthly SF Version
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "coe_h_d_and_s_review_monthly_sf_version",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/"
            "coe_h_d_and_s_review_monthly_sf_version"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_h_d_and_s_review_monthly_sf_version/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/"
            "coe_h_d_and_s_review_monthly_sf_version/daily/raw"
        ),
        "daily_stage_name": (
            "nh_coe_h_d_and_s_review_monthly_sf_version_daily_stage"
        ),
        "history_s3_base_path": (
            "apac_supply_chain/coe_h_d_and_s_review_monthly_sf_version/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/"
            "coe_h_d_and_s_review_monthly_sf_version/history/raw"
        ),
        "history_stage_name": (
            "nh_coe_h_d_and_s_review_monthly_sf_version_history_stage"
        ),
        "table_name_prefix": "NH_COE_H_D_AND_S_REVIEW_MONTHLY_SF_VERSION",
        "selected_output_columns": (
            NH_COE_H_D_AND_S_REVIEW_MONTHLY_SF_VERSION_OUTPUT_COLUMNS
        ),
        "unpivot_enabled": True,
        "unpivot_target_rows_per_batch": 400000,
        "full_refresh": False,
        "fill_missing_selected_output_columns": True,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # COE Horizon D2C Total
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": "COE_Horizon_D2C_Total",
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/" "COE_Horizon_D2C_Total"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_horizon_d2c_total/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/coe_horizon_d2c_total/daily/raw"
        ),
        "daily_stage_name": "nh_coe_horizon_d2c_total_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/coe_horizon_d2c_total/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/coe_horizon_d2c_total/history/raw"
        ),
        "history_stage_name": "nh_coe_horizon_d2c_total_history_stage",
        "table_name_prefix": "NH_COE_HORIZON_D2C_TOTAL",
        "selected_output_columns": NH_COE_HORIZON_D2C_TOTAL_OUTPUT_COLUMNS,
        "unpivot_enabled": True,
        "unpivot_target_rows_per_batch": 400000,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [1],
    },
    # -------------------------------------------------------------------------
    # Parts OOS Weekly 10686
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": NH_PARTS_OOS_WEEKLY_10686_CONFIG_NAME,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/"
            "Parts_OOS_Weekly_10686_76"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/parts_oos_weekly_10686/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/parts_oos_weekly_10686/daily/raw"
        ),
        "daily_stage_name": "nh_parts_oos_weekly_10686_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/parts_oos_weekly_10686/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/parts_oos_weekly_10686/history/raw"
        ),
        "history_stage_name": "nh_parts_oos_weekly_10686_history_stage",
        "table_name_prefix": "NH_PARTS_OOS_WEEKLY_10686",
        "selected_output_columns": (NH_PARTS_OOS_WEEKLY_10686_OUTPUT_COLUMNS),
        "unpivot_enabled": True,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # 321 Truck Details
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": NH_321_TRUCK_DETAILS_CONFIG_NAME,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/" "321_Truck_Details_14_1"
        ),
        "daily_s3_base_path": ("apac_supply_chain/truck_details_321/daily"),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/truck_details_321/daily/raw"
        ),
        "daily_stage_name": "nh_321_truck_details_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/truck_details_321/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/truck_details_321/history/raw"
        ),
        "history_stage_name": "nh_321_truck_details_history_stage",
        "table_name_prefix": "NH_TRUCK_DETAILS",
        "selected_output_columns": NH_321_TRUCK_DETAILS_OUTPUT_COLUMNS,
        "unpivot_enabled": False,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # COE Org Maintenance SF Version
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": NH_COE_ORG_MAINTENANCE_SF_VERSION_CONFIG_NAME,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/"
            "Org_Maintanance_109136_266"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/coe_org_maintenance_sf_version/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/coe_org_maintenance_sf_version/daily/raw"
        ),
        "daily_stage_name": ("nh_coe_org_maintenance_sf_version_daily_stage"),
        "history_s3_base_path": (
            "apac_supply_chain/coe_org_maintenance_sf_version/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/coe_org_maintenance_sf_version/history/raw"
        ),
        "history_stage_name": (
            "nh_coe_org_maintenance_sf_version_history_stage"
        ),
        "table_name_prefix": "NH_COE_ORG_MAINTENANCE_SF_VERSION",
        "selected_output_columns": (
            NH_COE_ORG_MAINTENANCE_SF_VERSION_OUTPUT_COLUMNS
        ),
        "unpivot_enabled": False,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": _DEFAULT_HISTORY_DEDUPE_SCOPE,
        "history_start_date": "",
        "history_and_incremental_allowed_weekdays": [0],
    },
    # -------------------------------------------------------------------------
    # Lead Time Maintenance
    # -------------------------------------------------------------------------
    {
        "enable": _DEFAULT_ENABLE,
        "config_name": NH_LEAD_TIME_MAINTENANCE_CONFIG_NAME,
        "sftp_folder": (
            "/NewHorizons/NewHorizons/Export_from_NH/"
            "Lead_Time_Maintenance_3391_1"
        ),
        "daily_s3_base_path": (
            "apac_supply_chain/lead_time_maintenance/daily"
        ),
        "daily_raw_s3_base_path": (
            "apac_supply_chain/lead_time_maintenance/daily/raw"
        ),
        "daily_stage_name": "nh_lead_time_maintenance_daily_stage",
        "history_s3_base_path": (
            "apac_supply_chain/lead_time_maintenance/history"
        ),
        "history_raw_s3_base_path": (
            "apac_supply_chain/lead_time_maintenance/history/raw"
        ),
        "history_stage_name": "nh_lead_time_maintenance_history_stage",
        "table_name_prefix": "NH_LEAD_TIME_MAINTENANCE",
        "selected_output_columns": (NH_LEAD_TIME_MAINTENANCE_OUTPUT_COLUMNS),
        "input_csv_delimiter": "comma",
        "unpivot_enabled": False,
        "full_refresh": False,
        "sftp_keepalive_interval": _DEFAULT_SFTP_KEEPALIVE_INTERVAL,
        "sftp_timeout": _DEFAULT_SFTP_TIMEOUT,
        "download_chunk_size": _DEFAULT_DOWNLOAD_CHUNK_SIZE,
        "download_max_retries": _DEFAULT_DOWNLOAD_MAX_RETRIES,
        "snowflake_statement_timeout_seconds": (
            _DEFAULT_SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS
        ),
        "history_dedupe_scope": "all",
        "history_start_date": "",
    },
]
