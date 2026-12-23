"""Shared constants for the apac_supply_chain project."""

from typing import Any, Final

from dagster import EnvVar
from sharkninja.apac_supply_chain.new_horizon_constant import (
    SFTP_INGESTION_CONFIGS as NH_SFTP_INGESTION_CONFIGS,
)
from sharkninja.common import division

GROUP_NAME: Final = "apac_supply_chain"
SFTP_INGESTION_CONFIGS: Final[list[dict[str, Any]]] = NH_SFTP_INGESTION_CONFIGS

# SharePoint base URL
SHAREPOINT_BASE_URL: Final = "https://europro365.sharepoint.com:"

# CAT Source Report
# CAT Source required columns and table name
CAT_SOURCE_REQUIRED_COLUMNS: Final = [
    "no",
    "creation_date",
    "savings_type",
    "savings_outcome",
    "purchasing_category",
    "sub_category",
    "owner",
    "model_family",
    "item",
    "supplier",
    "supplier_site",
    "sub_supplier",
    "component",
    "previous_price",
    "new_price",
    "unit_saving_$",
    "unit_saving_%",
    "effective_date",
    "end_date",
    "price_change_type",
    "price_category",
    "special_events",
    "reason_for_changes",
    "actions",
    "confidence_level",
    "2024_potential_saving_volume",
    "2024_volume",
    "2024_saving",
    "opportunity_buy",
    "2025_volume",
    "2025_saving",
    "2026_volume",
    "2026_saving",
    "category_folder",
    "file_name",
    "created_timestamp",
]

CAT_REPORT_SHAREPOINT_SITE_NAME: Final = (
    "/teams/ChinaSupplyChainCommercialTeam-CATReportFile"
)
CAT_ROOT_FOLDER: Final = "1, CAT Report Files"
CAT_COST_TRACKER_SUB_FOLDER: Final = (
    "Cost tracker - potential savings and action log"
)
CAT_REPORT_FILE_PREFIX: Final = "Cost tracker"
CAT_REPORT_S3_BASE_PATH: Final = "apac_supply_chain/cat_report_cost_tracker"
CAT_REPORT_STAGE_NAME: Final = "cat_report_cost_tracker_stage"
CAT_SOURCE_SNOWFLAKE_TABLE: Final = "CAT_SOURCE_ALL"
CAT_REPORT_DOMAIN_NAME: Final = division.DomainName("cat_report_files")
CAT_REPORT_FILE_PATTERN: Final = r".*Cost tracker.*\.csv"

# CBOM Report
CBOM_SHAREPOINT_SITE_NAME: Final = (
    "/teams/DataAnalyticsandBusinessIntelligence-Dataengineeringinternal"
)
CBOM_SHAREPOINT_ROOT_FOLDER: Final = "data_integrations"
CBOM_SHAREPOINT_ROOT_SUB_FOLDER: Final = "SRM/CBOM/"
CBOM_S3_BASE_PATH: Final = "apac_supply_chain/cbom"
CBOM_SHEET_NAME: Final = "CBOM"
CBOM_TABLE_NAME_DETAIL: Final = "cbom_detail"
CBOM_STAGE_NAME_DETAIL: Final = "cbom_stage"
CBOM_EXPECTED_COLUMNS = [
    "item_no",
    "sn_item_no",
    "name",
    "alternative_name",
    "country_of_origin",
    "part_supplier",
    "part_type",
    "part_sub_type",
    "critical_part_yes_or_no",
    "base_model",
    "quantity_used",
    "unit_of_measure_uom",
    "height_mm",
    "width_mm",
    "depth_mm",
    "volume_mm3",
    "calculated_weight_g",
    "net_weight_actual_measured_weight",
    "gross_weight_includes_runner_weight",
    "top_assembly",
    "sub_assembly",
    "material_category",
    "material_sub_category",
    "material_grade",
    "material_ul_file_no",
    "material_manufacturer",
    "product_category",
    "product_sub_category",
    "company",
    "project_stage",
    "model_family",
    "model_no",
    "build_name_for_pivot",
    "material_group",
    "weight_for_cost",
    "q_ty_cav_per_mold",
    "molding_machine_tons",
    "est_cycle_time_sec",
    "daily_output",
    "oem_supplier",
    "purchase_make_in_house",
    "category_material_service",
    "quote_date",
    "cost_per_uom",
    "amount_of_uom_per_part",
    "uom_waste_per_part",
    "tonnage_rate_day",
    "material_cost_per_part",
    "moulding_cost_labor_machine",
    "cost_per_part_usd",
    "total_cost_usd",
    "cost_per_part_local_currency",
    "total_cost_local_currency",
    "purchase_currency",
    "exchange_rate_us_rmb",
    "cost_confidence",
    "remark",
    "sku",
    "build_stage",
    "manufacture",
    "version",
    "local_currency",
    "exchange_rate_us_local_currency",
    "vat",
    "file_name",
    "created_timestamp",
]

CBOM_HEADER_KEYWORDS = ["Item No.", "SN Item No.", "Name"]

# Cosmos Material Cost
COSMOS_MATERIAL_S3_FILE_EXTENSION: Final = "csv"
COSMOS_MATERIAL_SHAREPOINT_SITE_NAME: Final = "/teams/COSTDATAFORSNOWFLAKE"
COSMOS_MATERIAL_SHAREPOINT_LIBRARY_NAME: Final = "Documents"
COSMOS_MATERIAL_SHAREPOINT_FOLDER: Final = "MATERIAL DATA"
COSMOS_MATERIAL_FILE_NAME: Final = "Cosmos_material cost table design_V1.xlsx"
COSMOS_MATERIAL_S3_BASE_PATH: Final = "apac_supply_chain/cosmos_material_cost"
COSMOS_MATERIAL_STAGE_NAME: Final = "cosmos_material_cost_stage"
COSMOS_MATERIAL_TABLE_NAME: Final = "cosmos_material_cost"

# Supplier Mapping
SM_SFTP_FOLDER: Final = "/NewHorizons/NewHorizons"
SM_SFTP_MINIMUM_AGE: Final = 300
SM_SFTP_FILE_NAME: Final = "SupplierFullnamevsNickname.zip"
SM_S3_BASE_PATH: Final = "apac_supply_chain/suoplier_mapping"
SM_TABLE_NAME: Final = "supplier_mapping"
SM_STAGE_NAME: Final = "supplier_mapping_stage"

# Sub Category
SUB_CAT_SHAREPOINT_SITE_NAME: Final = "/sites/SNJSPFPO"
SUB_CAT_SHAREPOINT_ROOT_FOLDER: Final = "General"
SUB_CAT_SHAREPOINT_ROOT_SUB_FOLDER: Final = "FPO- Power BI"
SUB_CAT_S3_BASE_PATH: Final = "apac_supply_chain/sub_category"
SUB_CAT_FILE_NAME_PREFIX: Final = "Sub-category new"
SUB_CAT_SHEET_NAME: Final = "Sheet1"
SUB_CAT_TABLE_NAME: Final = "sub_category"
SUB_CAT_STAGE_NAME: Final = "sub_category_stage"

# FPO Mapping
FPO_SHAREPOINT_SITE_NAME: Final = "/sites/SNJSPFPO"
FPO_SHAREPOINT_ROOT_FOLDER: Final = "General"
FPO_SHAREPOINT_ROOT_SUB_FOLDER: Final = "FPO- Power BI"
FPO_HISTORY_FILE_SUB_FOLDER: Final = "FPO_2025Old"

# FPO History
FPO_HISTORY_S3_BASE_PATH: Final = "apac_supply_chain/fpo/history"
FPO_HISTORY_FILE_NAME_PREFIX: Final = "Historical FPO"
FPO_HISTORY_TABLE_NAME: Final = "fpo_history"
FPO_HISTORY_STAGE_NAME: Final = "fpo_history_stage"

# FPO Daily Report
FPO_DAILY_S3_BASE_PATH: Final = "apac_supply_chain/fpo/daily_file"
FPO_DAILY_FILE_SUB_FOLDER: Final = "Daily FPO"
FPO_DAILY_TABLE_NAME: Final = "fpo_daily_records"
FPO_DAILY_SHEET_NAME: Final = "RAW DATA"
FPO_DAILY_STAGE_NAME: Final = "fpo_daily_stage"

# FPO Daily Expected Columns (standardized schema)
FPO_DAILY_EXPECTED_COLUMNS: Final = [
    "item",
    "model_family",
    "supplier_nickname",
    "supplier_site",
    "category",
    "sub_category",
    "unit_parts_display",
    "npd_legacy",
    "fob",
    "volume",
    "value",
    "month",
    "po_line",
    "po_type",
    "updatedpo_line_1",
    "po_number",
    "cargo_ready_date",
    "psi_status",
    "dual_single_source",
    "regions",
    "supplier_location",
    "china_sea",
    "data_source_na_team_data",
    "data_type",
    "w_h",
    "ship_to_country_region",
    "entity",
    "po_creation_date",
    "latest_loading_date",
    "request_delivery_date",
    "loading_hand_over_date",
    "promised_delivery_date",
    "on_board_date",
    "year",
    "vessel_etd",
    "brand",
    "shipment_priority",
    "loading_port",
    "etd_date",
    "etd_wk",
    "order_type",
    "user_item_type",
    "supplier_group_name",
    "po_type_override",
    "comments",
    "action",
    "071_item_primary_org",
    "lifecycle_phase",
    "301_Models_for_US",
    "file_name",
    "created_timestamp",
]

# Processing mode - set to False to process all files, or True to process only latest file
FPO_DAILY_PROCESS_LATEST_ONLY: Final = (
    False  # Process ALL files for production
)

# FPO Weekly Report
FPO_WEEKLY_S3_BASE_PATH: Final = "apac_supply_chain/fpo/weekly_file"
FPO_WEEKLY_FILE_SUB_FOLDER: Final = "Daily FPO"
FPO_WEEKLY_TABLE_NAME: Final = "fpo_weekly_records"
FPO_WEEKLY_SHEET_NAME: Final = "RAW DATA"
FPO_WEEKLY_STAGE_NAME: Final = "fpo_weekly_stage"

# FPO Weekly Expected Columns (standardized schema)
FPO_WEEKLY_EXPECTED_COLUMNS: Final = FPO_DAILY_EXPECTED_COLUMNS

# All Project Tracker
PROJECT_TRACKER_SHAREPOINT_SITE_NAME: Final = (
    "/teams/APACEngineeringProgressHub"
)
PROJECT_TRACKER_ROOT_FOLDER: Final = "Trackers"
PROJECT_TRACKER_FILE_NAME: Final = "All Projects Tracker V2.xlsx"
PROJECT_TRACKER_S3_FILE_NAME: Final = "All_Projects_Tracker_V1.xlsx"
PROJECT_TRACKER_SHEET_NAME: Final = "ALL PROJECTS"
PROJECT_TRACKER_S3_BASE_PATH: Final = (
    "apac_supply_chain/centralized_project_tracker"
)
PROJECT_TRACKER_TABLE_NAME: Final = "centralized_project_tracker"
PROJECT_TRACKER_STAGE_NAME: Final = "centralized_project_tracker_stage"

# PO SO Summary
PO_SO_SFTP_ROOT_FOLDER: Final = "BIRports-POSO Summary"
PO_SO_S3_BASE_PATH: Final = "apac_supply_chain/po_so"
PO_SO_RAW_S3_BASE_PATH: Final = "apac_supply_chain/po_so/raw"
PO_SO_TABLE_NAME: Final = "po_so_summary_table"
PO_SO_STAGE_NAME: Final = "po_so_stage"
PO_SO_PROCESS_LATEST_ONLY: Final = False
PO_SO_START_DATE_STR: Final = "2025-11-14"  # Format: YYYY-MM-DD
PO_SO_EXCLUDED_FILES: Final = [
    "APAC PO&SO Summary Report_20251114_0600_1763100010452.xlsx",
]
PO_SO_SFTP_KEEPALIVE_INTERVAL: Final = 30
PO_SO_SFTP_TIMEOUT: Final = 300
PO_SO_DOWNLOAD_CHUNK_SIZE: Final = 1024 * 1024  # 1MB
PO_SO_DOWNLOAD_MAX_RETRIES: Final = 5

# Tariff Report
TARIFF_SP_SITE_REL: Final = "/teams/TariffDatabase"
TARIFF_SP_SITE_REL_UAT: Final = "/teams/TariffDatabase/UATFolder"
TARIFF_SP_FILE_PREFIX: Final = "Global Tariff Database"
TARIFF_S3_BASE_PATH: Final = "apac_supply_chain/tariff"
TARIFF_SF_STAGE_NAME: Final = "tariff_stage"
TARIFF_SF_TABLE_PREFIX: Final = "TARIFF_"
TARIFF_HISTORY_S3_BASE_PATH: Final = "apac_supply_chain/tariff_history"
TARIFF_HISTORY_SF_STAGE_NAME: Final = "tariff_history_stage"
TARIFF_HISTORY_SF_TABLE_NAME: Final = "tariff_history"
TARIFF_ALLOWED_SHEET_CHARS_REGEX: Final = r"[^A-Za-z0-9]+"

# Tariff Forced Labor Report
TARIFF_FORCED_LABOR_DAILY_S3_BASE_PATH: Final = (
    "apac_supply_chain/tariff_forced_labor"
)
TARIFF_FORCED_LABOR_DAILY_SF_STAGE_NAME: Final = "tariff_forced_labor_stage"
TARIFF_FORCED_LABOR_DAILY_SF_TABLE_PREFIX: Final = "TARIFF_FORCED_LABOR_"
TARIFF_FORCED_LABOR_SP_SITE_NAME: Final = "/teams/TariffDatabase"
TARIFF_FORCED_LABOR_ROOT_FOLDER: Final = "UATFolder"
TARIFF_FORCED_LABOR_HISTORY_S3_BASE_PATH: Final = (
    "apac_supply_chain/tariff_forced_labor_history"
)
TARIFF_FORCED_LABOR_HISTORY_SF_STAGE_NAME: Final = (
    "tariff_forced_labor_history_stage"
)
TARIFF_FORCED_LABOR_HISTORY_SF_TABLE_NAME: Final = (
    "tariff_forced_labor_history"
)

# SRM Container Loading (from China SFTP)
SRM_CONTAINER_SFTP_ROOT_FOLDER: Final = "SRM_Container_Loading_Report"
SRM_CONTAINER_S3_BASE_PATH: Final = "apac_supply_chain/srm_container"
SRM_CONTAINER_RAW_S3_BASE_PATH: Final = "apac_supply_chain/srm_container/raw"
SRM_CONTAINER_TABLE_NAME: Final = "srm_container_loading"
SRM_CONTAINER_STAGE_NAME: Final = "srm_container_stage"
SRM_CONTAINER_PROCESS_LATEST_ONLY: Final = True
SRM_CONTAINER_START_DATE_STR: Final = "2025-07-26"  # Format: YYYY-MM-DD
SRM_CONTAINER_EXCLUDED_FILES: Final[list[str]] = []
SRM_CONTAINER_SFTP_KEEPALIVE_INTERVAL: Final = 30
SRM_CONTAINER_SFTP_TIMEOUT: Final = 300
SRM_CONTAINER_DOWNLOAD_CHUNK_SIZE: Final = 1024 * 1024  # 1MB
SRM_CONTAINER_DOWNLOAD_MAX_RETRIES: Final = 5

# Generic VAVE ingestion configurations
# Add new trackers here without changing ingestion code.
VAVE_INGESTION_CONFIGS: Final[list[dict[str, Any]]] = [
    {
        "config_name": "home_environment",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-SharkPCandHE",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker Home Environment V0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["AirPurifier", "OutdoorTool", "FAN"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/home_environment",
        "table_name": "vave_home_environment",
    },
    {
        "config_name": "robotics",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-SharkRobot",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker Robotics V0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["Robotics"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/robotics",
        "table_name": "vave_robotics",
    },
    {
        "config_name": "motorized",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-NINJAMotorizedVAVE",
        "sharepoint_folder_path": "Financial VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker Motorized A0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["Motorized"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/motorized",
        "table_name": "vave_motorized",
    },
    {
        "config_name": "coffee_kettle",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-NinjaBeverageVAVE",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker Coffee & Kettle V0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["Coffee&Kettle"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/coffee_kettle",
        "table_name": "vave_coffee_kettle",
    },
    {
        "config_name": "corded",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-SharkCordedVacuumVAVE",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker Corded V0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["Corded"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/corded",
        "table_name": "vave_corded",
    },
    {
        "config_name": "cordless",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-SharkCordlessVacuumVAVE",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker Cordless V0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["CordlessVacuum"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/cordless",
        "table_name": "vave_cordless",
    },
    {
        "config_name": "steam_vacmop",
        "sharepoint_site_name": (
            "/teams/SharkNinjaVAVESummary-"
            "SharkExtractionandHardFloorCleaningVAVE"
        ),
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker Steam and VacMop",
        "file_name_match_type": "prefix",
        "sheet_name": ["DCC&Hardfloor"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/steam_vacmop",
        "table_name": "vave_steam_vacmop",
    },
    {
        "config_name": "hair_dryer_skin_care",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-SharkPCandHE",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker Hair Dryer & Skin Care V0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["Beauty", "SkinCare"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/hair_dryer_skin_care",
        "table_name": "vave_hair_dryer_skin_care",
    },
    {
        "config_name": "north_heated",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-NINJAHeatedVAVE",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker North Heated V0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["IndoorAirFryer", "OtherIndoor", "Outdoor"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/north_heated",
        "table_name": "vave_north_heated",
    },
    {
        "config_name": "south_heated",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-NINJAHeatedVAVE",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker South Heated V0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["IndoorAirFryer", "OtherIndoor", "Outdoor"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/south_heated",
        "table_name": "vave_south_heated",
    },
    {
        "config_name": "kitchenware",
        "sharepoint_site_name": "/teams/SharkNinjaVAVESummary-NINJAKitchenwareVAVE",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "2026 VE New Tracker Kitchenware V0.xlsm",
        "file_name_match_type": "exact",
        "sheet_name": ["Kitchenware"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/kitchenware",
        "table_name": "vave_kitchenware",
    },
]


# File Format Names
PARSE_HEADER_FILE_FORMAT: Final = "apac_supply_chain_file_format_parse_header"
SKIP_HEADER_FILE_FORMAT: Final = "apac_supply_chain_file_format_skip_header"
# New Horizon has its own format. Other APAC loaders recreate the shared one.
NH_SKIP_HEADER_FILE_FORMAT: Final = "new_horizon_file_format_skip_header"

# TMS Tooling List
TMS_TOOLING_LIST_CONFIG_NAME: Final = "tms_tooling_list"
TMS_SFTP_INGESTION_CONFIGS: Final[list[dict[str, Any]]] = [
    {
        "enable": True,
        "config_name": TMS_TOOLING_LIST_CONFIG_NAME,
        "sftp_folder": "/TMS_SF",
        "daily_s3_base_path": "apac_supply_chain/tms_tooling_list/daily",
        "daily_raw_s3_base_path": (
            "apac_supply_chain/tms_tooling_list/daily/raw"
        ),
        "daily_stage_name": "tms_tooling_list_daily_stage",
        "table_name_prefix": "TMS_TOOLING_LIST",
        "selected_output_columns": (),
        "fill_missing_selected_output_columns": False,
        "excel_skiprows": 4,
        "unpivot_enabled": False,
        "full_refresh": False,
        "latest_batch_only": True,
        "sftp_keepalive_interval": 30,
        "sftp_timeout": 300,
        "download_chunk_size": 1048576,
        "download_max_retries": 5,
        "snowflake_statement_timeout_seconds": 1800,
        "history_dedupe_scope": "year",
        "history_start_date": "",
    },
]

# Snowflake variables
APAC_SNOWFLAKE_DATABASE: Final = EnvVar("APAC_SNOWFLAKE_DATABASE").get_value()
APAC_SNOWFLAKE_SCHEMA: Final = EnvVar("APAC_SNOWFLAKE_SCHEMA").get_value()
