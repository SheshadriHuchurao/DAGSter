# New Horizon Workflow (APAC Supply Chain)

Detailed technical documentation for all New Horizon assets under `assets/new_horizon`.

---

## Overview

The New Horizon framework ingests multiple APAC planning exports from SFTP, stages raw files to S3, transforms them into processed CSV datasets, and loads them to Snowflake.

Each New Horizon dataset is implemented as:

1. A per-dataset asset module in `assets/new_horizon/*.py`
2. A shared config entry in `new_horizon_constant.py`
3. A shared three-stage execution pipeline in `resources/new_horizon_pipeline.py`

Common execution chain for both daily and history runs:

1. SFTP -> S3 raw (`run_sftp_to_s3_raw_stage`)
2. S3 raw -> S3 processed (`run_raw_to_processed_stage`)
3. S3 processed -> Snowflake (`run_s3_to_snowflake_stage`)

---

## Asset Inventory

All files in `assets/new_horizon` define one daily asset and one history asset by calling `make_new_horizon_assets(...)`.

| Asset module | Config name | Daily asset | History asset |
|---|---|---|---|
| `nh_capacity.py` | `nh_capacity` | `new_horizon_capacity_daily_load` | `new_horizon_capacity_history_load` |
| `lead_time_maintenance.py` | `nh_lead_time_maintenance` | `new_horizon_lead_time_maintenance_daily_load` | `new_horizon_lead_time_maintenance_history_load` |
| `parts_oos_weekly_10686.py` | `nh_parts_oos_weekly_10686` | `new_horizon_parts_oos_weekly_10686_daily_load` | `new_horizon_parts_oos_weekly_10686_history_load` |
| `nh_321_truck_details.py` | `nh_321_truck_details` | `new_horizon_321_truck_details_daily_load` | `new_horizon_321_truck_details_history_load` |
| `coe_org_maintenance_sf_version.py` | `coe_org_maintenance_sf_version` | `new_horizon_coe_org_maintenance_sf_version_daily_load` | `new_horizon_coe_org_maintenance_sf_version_history_load` |
| `new_horizon_coe_item_safety_stock_by_month_upload_sf_version.py` | `coe_item_safety_stock_by_month_upload_sf_version` | `new_horizon_coe_item_safety_stock_by_month_upload_sf_version_daily_load` | `new_horizon_coe_item_safety_stock_by_month_upload_sf_version_history_load` |
| `nh_001_item_file_17_1.py` | `nh_001_item_file_17_1` | `new_horizon_001_item_file_17_1_daily_load` | `new_horizon_001_item_file_17_1_history_load` |
| `nh_002_2_item_safety_stock_by_month_upload.py` | `nh_002_2_item_safety_stock_by_month_upload` | `new_horizon_002_2_item_safety_stock_by_month_upload_daily_load` | `new_horizon_002_2_item_safety_stock_by_month_upload_history_load` |
| `nh_exp_eta_etd.py` | `nh_exp_eta_etd` | `new_horizon_exp_eta_etd_daily_load` | `new_horizon_exp_eta_etd_history_load` |
| `coe_global_inventory_projection_sf_version.py` | `coe_global_inventory_projection_sf_version` | `new_horizon_coe_global_inventory_projection_daily_load` | `new_horizon_coe_global_inventory_projection_history_load` |
| `coe_global_inv_proj_suggested_pos_sf_version.py` | `coe_global_inv_proj_suggested_pos_sf_version` | `new_horizon_pos_daily_load` | `new_horizon_pos_history_load` |
| `weekly_by_market_wos_coe.py` | `weekly_by_market_wos_coe` | `new_horizon_weekly_by_market_wos_coe_daily_load` | `new_horizon_weekly_by_market_wos_coe_history_load` |
| `h_d_and_s_review_weekly_27_1.py` | `h_d_and_s_review_weekly_27_1` | `new_horizon_h_d_and_s_review_weekly_27_1_daily_load` | `new_horizon_h_d_and_s_review_weekly_27_1_history_load` |
| `weekly_by_market_wos_coe_ddp.py` | `weekly_by_market_wos_coe_ddp` | `new_horizon_weekly_by_market_wos_coe_ddp_daily_load` | `new_horizon_weekly_by_market_wos_coe_ddp_history_load` |
| `coe_500_supply_plan.py` | `coe_500_supply_plan` | `new_horizon_coe_500_supply_plan_daily_load` | `new_horizon_coe_500_supply_plan_history_load` |
| `test_3_supplier_projections_coe.py` | `test_3_supplier_projections_coe` | `new_horizon_test_3_supplier_projections_coe_daily_load` | `new_horizon_test_3_supplier_projections_coe_history_load` |
| `nh_52_week_plan_supply_ops_coe.py` | `52_week_plan_supply_ops_coe` | `new_horizon_52_week_plan_supply_ops_coe_daily_load` | `new_horizon_52_week_plan_supply_ops_coe_history_load` |

---

## Execution Model

### Factory pattern

`make_new_horizon_assets(...)` creates two Dagster assets for each config:

- Daily asset: executes pipeline with `run_type="daily"`
- History asset: executes pipeline with `run_type="history"`

Both assets use the same resources:

- `nh_capacity_sftp_resource` (SFTP)
- `s3_resource` (S3)
- `snowflake` (Snowflake)

### Date folder resolution

Date-folder behavior is centralized in `_resolve_date_folder(...)`:

- Daily: `%Y%m%d%H%M%S`
- History with `full_refresh=True`: `%Y-%m-%d`
- History with `full_refresh=False`: `%Y`

This date folder is used consistently by raw, processed, and load stages for path alignment.

---

## Stage 1: SFTP -> S3 Raw

Implemented in `resources/new_horizon_raw.py`.

Responsibilities:

1. List files from configured `sftp_folder`
2. Apply eligibility filters
3. Skip already uploaded raw files by scanning the configured dedupe prefix
4. Upload selected files to raw S3 as `.gz`

Important controls:

- `full_refresh` influences date-folder mode but raw dedupe is still applied
- `history_start_date` filters history files by source file date
- `history_and_incremental_allowed_weekdays` filters by source weekday (Monday=0)
- `min_file_age_seconds` avoids ingesting in-progress source files
- `download_chunk_size`, `download_max_retries`, `sftp_timeout`, `sftp_keepalive_interval`

Resilience behavior:

- Per-file transfer retries exist at download level
- Batch upload pass retries are failed-subset only, so successful files are not retried in later passes
- Across reruns, already uploaded raw `.gz` files are skipped by raw dedupe logic

---

## Stage 2: Raw -> Processed

Implemented in `resources/new_horizon_processed.py`.

Responsibilities:

1. Read raw gzip files from S3
2. Parse and normalize data
3. Apply configured column selection and optional missing-column fill
4. Optional unpivot transformation
5. Write processed CSV to S3

Incremental behavior:

- For `full_refresh=False`, pending raw keys exclude files already present in processed S3 lookup path
- For `full_refresh=True`, processed dedupe is bypassed and all pending raw keys for the run context are considered
- Optional per-run limiter for history (`history_max_files_per_run`) can throttle large backfills

Parsing controls:

- `csv_on_bad_lines`
- `input_csv_delimiter` with supported explicit values and auto-detection

---

## Stage 3: Processed -> Snowflake

Implemented in `resources/new_horizon_load.py`.

Responsibilities:

1. Ensure the stage and the New Horizon file format
   - `new_horizon_file_format_skip_header` sets `ESCAPE_UNENCLOSED_FIELD = NONE`.
   - A backslash in a value loads as text. It does not break the row.
2. Group files by logical table prefix key
3. Select files per group (daily latest vs history selection)
4. Create/refresh table schema from source header when required
5. Execute `COPY INTO` and summarize outcomes

Selection behavior:

- Daily: loads latest file per group
- History + `full_refresh=True`: selects full group and uses `FORCE=TRUE`
- History + `full_refresh=False`: excludes already loaded file names from Snowflake table `file_name` history

History lower-bound control:

- `history_start_date` is applied before grouping/load selection

---

## Configuration Reference (Per Dataset)

All New Horizon datasets are configured in `SFTP_INGESTION_CONFIGS` inside `new_horizon_constant.py`.

Core keys:

- `config_name`
- `sftp_folder`
- `daily_s3_base_path`, `daily_raw_s3_base_path`, `daily_stage_name`
- `history_s3_base_path`, `history_raw_s3_base_path`, `history_stage_name`
- `table_name_prefix`
- `selected_output_columns`
- `full_refresh`
- `unpivot_enabled`
- `history_start_date`
- `history_dedupe_scope` (`year` or `all`)
- `history_and_incremental_allowed_weekdays` (optional)
- transfer/runtime tuning keys (`sftp_timeout`, `download_chunk_size`, etc.)

Notable active weekday controls:

- `test_3_supplier_projections_coe`: `history_and_incremental_allowed_weekdays=[0]`
- `weekly_by_market_wos_coe`: `history_and_incremental_allowed_weekdays=[0]`

### Lead Time Maintenance

The Lead Time Maintenance export is a comma-delimited CSV delivered on
weekdays to:

`/NewHorizons/NewHorizons/Export_from_NH/Lead_Time_Maintenance_3391_1`

The supplied filename uses the spelling `Maintainance`; the folder and
Snowflake names use “Maintenance”. The existing New Horizon pipeline groups
the files by their first filename token.

The first filename token (`Lead`) is the New Horizon table group key. The
pipeline uses `APAC_SNOWFLAKE_DATABASE` and `APAC_SNOWFLAKE_SCHEMA`, and
generates these tables:

- `NH_LEAD_TIME_MAINTENANCE_LEAD_DAILY`: latest daily snapshot
- `NH_LEAD_TIME_MAINTENANCE_LEAD_HISTORY`: incremental history, skipping
  files already recorded in Snowflake

Both schedules run on weekdays at 14:15 `America/New_York`, after the
expected noon SFTP delivery. The normalized CSV columns from the supplied
screenshot are `planning_dc_group_desc`,
`052a_pre_processing_lead_time`, `052b_process_lead_time`,
`052c_factory_to_port`, `052d_ocean_transit`, and `052e_port_to_dc`.

### COE Item Safety Stock by Month Upload SF Version

The legacy COE/SF-version integration continues reading its original folder:

`/NewHorizons/NewHorizons/Export_from_NH/coe_item_safety_stock_by_month_upload_sf_version`

### 002_2 Item Safety Stock by Month Upload

The separate `002_2` assets read the report from:

`/NewHorizons/NewHorizons/Export_from_NH/002_2_Item_Safety_Stock_by_Month_Upload_4931_1`

The source columns shown are `Item Code`, `DC Desc`, `Series Name`, and
numbered month columns such as `001 Current Month`. These normalize to
`item_code`, `dc_desc`, `series_name`, and `001_current_month`.

The config sets `unpivot_enabled=True`.
The shared processor recognizes only date-formatted month headers.
It does not unpivot numbered month columns to `attribute` and `value`.
No output-column restriction applies, so the processor keeps those source
columns in wide form. The Snowflake table group key is
`002`, derived from the source filename. The tables are
`NH_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_002_DAILY` and
`NH_ITEM_SAFETY_STOCK_BY_MONTH_UPLOAD_002_HISTORY`.

The daily schedule runs at 14:30 `America/New_York`; the history schedule runs
on Monday every six hours in `Asia/Shanghai`.

### Parts OOS Weekly 10686

The pipeline reads the Parts OOS Weekly report from:

`/NewHorizons/NewHorizons/Export_from_NH/Parts_OOS_Weekly_10686_76`

Its source columns normalize to `item_type_desc`, `model_family_desc`,
`item_code`, `region_desc`, `dc_desc`, `071_item_primary_org`,
`291_item_current_phase_code`, `series_name`, `009_moq_item_dc`, and
`012_ord_multiple`. When present, date-formatted columns become `attribute`
and `value`. The processor then retains the configured output columns. The
filename group key is `Parts`. The target tables are
`NH_PARTS_OOS_WEEKLY_10686_PARTS_DAILY` and
`NH_PARTS_OOS_WEEKLY_10686_PARTS_HISTORY`.

The daily schedule runs every day at 14:15 `America/New_York`; the history
schedule runs on Monday every six hours in `Asia/Shanghai`.

### 321 Truck Details

The pipeline reads the 321 Truck Details report from:

`/NewHorizons/NewHorizons/Export_from_NH/321_Truck_Details_14_1`

The supplied columns normalize to `model_family_desc`, `item_code`,
`dc_desc`, `355c_order_approval`, `has_bpa`, `013_item_status`, `asl_flag`,
`351_release_status`, `291_item_current_phase_code`, `sub_category_desc`,
`item_type_desc`, `vendor_desc`, `352m_manager_approval_needed`,
`352r_manager_approval_reason`, `355n_is_wk1_to_wk5`,
`365b_weeks_from_order`, `355d_order_approval_by`, `355e_approve_time`,
`355g_manager_approval_by`, `367_revised_dc`, `367m_mapped_dc`,
`367a_revised_dc_override`, `459a_channel_information`,
`009a_shipping_moq_item_dc`, `342_rec_truck_qty`, `343_truck_qty_ovr`,
`344_truck_qty_final`, `344q_moq_vs_truck_qty_final`, `365a_ord_date`,
`365b_requested_delivery_date`, `365a_initial_indc_date`,
`457a_nh_pr_number`, `458a_line_no`, `447_requisitioning_bu`,
`419_final_customer_po_no`, `437_inspection_required`, `438_inspection_date`,
`454a_uom`, `455a_npd_legacy`, `444_shipping_method`,
`445_shipment_priority`, `500e_certificate_status`, `439_comments`,
`442_so_requested_date`, `443_so_request_end_date`,
`500t_tracking_number`, and `009_moq_item_dc`. The data remains wide.

The filename group key is `321`; target tables are
`NH_TRUCK_DETAILS_321_DAILY` and `NH_TRUCK_DETAILS_321_HISTORY`. The daily
schedule is at 14:15 `America/New_York`; history runs on Monday every six
hours in `Asia/Shanghai`.

### COE Org Maintenance SF Version

The pipeline reads the COE Org Maintenance SF Version report from:

`/NewHorizons/NewHorizons/Export_from_NH/Org_Maintanance_109136_266`

Its columns normalize to `dc_code`, `type_desc`, `legal_entity_desc`,
`083d_org_sfo_warehouse`, `083aro_org_planning_dc`,
`083bro_org_planning_dc_group`, and `083cro_org_region`. The data remains
wide. The filename group key is `COE`; target tables are
`NH_COE_ORG_MAINTENANCE_SF_VERSION_COE_DAILY` and
`NH_COE_ORG_MAINTENANCE_SF_VERSION_COE_HISTORY`.

The daily schedule is at 14:15 `America/New_York`; history runs on Monday
every six hours in `Asia/Shanghai`.

### 001 Item File 17-1

The pipeline reads the 001 Item File 17-1 report from:

`/NewHorizons/NewHorizons/Export_from_NH/001_Item_File_17_1`

Its 76 supplied columns normalize to `item_type_desc`, `item_code`, `dc_desc`,
`model_family_desc`, `946_export_to_apac`, `buy_flag_desc`, `vendor_desc`,
`291_item_current_phase_code`, `sub_category_desc`, `na_planner_desc`,
`abc_desc`, `010a_item_dc_alloc_priority`, `010_item_paper_trans_flag`,
`011_item_case_pack`, `category_desc`, `model_family_group_desc`,
`brand_desc`, `028_item_buy_flag_ovr`, `009_moq_item_dc`,
`012_ord_multiple`, `009a_shipping_moq_item_dc`,
`012a_shipping_ord_multiple`, `009c_moq_ovr_flag`, `013_item_status`,
`355_local_flag`, `355b_local_flag_ovr`, `355f_local_flag_final`,
`has_bpa_edit`, `465_keep_forecast_ovr`, `466_ir_adj_clear_flag`,
`033_ss_choice`, `099_plan_svc_lvl`, `031_plan_wos`, `201_ss_ovr`,
`034_home_shopping_flag`, `033a_min_inv`, `033b_max_inv`,
`026_next_avail_order_date`, `027a_prod_start_date`,
`027b_prod_end_date`, `026a_fcst_start_date`, `026b_fcst_end_date`,
`034_demand_loss_recov_rate`, `047_copy_proposed_event_original_flag`,
`032_std_lead_time_nominal`, `032a_pre_processing_lead_time`,
`032b_process_lead_time`, `050_total_transit_time`,
`050a_factory_to_port`, `050_ocean_transit`, `050b_port_to_dc`,
`032b_post_process_lead_time`, `017_item_planner`, `014_item_gtin`,
`055a_kit_flag_export`, `015_item_ean_code`, `019_item_upc`,
`018_erp_item_number`, `069_item_type`, `021_shelf_life_d`,
`292_item_channel`, `293_item_inventory_type`,
`050_transit_time_overwrite`, `030_max_dos`, `068_item_club_sku`,
`080a_netting_backward_wks`, `080b_netting_forward_wks`,
`070_item_fcst_status`, `071_item_primary_org`, `072_item_box_group`,
`073_item_base_sell_price`, `074_item_market_sku`,
`075_item_container_units_20gp`, `076_item_container_units_40gp`,
`077_item_container_units_40hc`, and `078_item_container_units_45gp`.
The data remains wide.

The filename group key is `001`; target tables are
`NH_ITEM_FILE_17_1_001_DAILY` and `NH_ITEM_FILE_17_1_001_HISTORY`. The daily
schedule is at 14:15 `America/New_York`; history runs on Monday every six
hours in `Asia/Shanghai`.

---

## Schedule Matrix

The updated daily refreshes run once at 14:00 or 14:30 in `America/New_York`.
The other New Horizon schedules use `Asia/Shanghai`.

| Schedule definition | Cron | Time zone | Local schedule |
|---|---|---|---|
| `apac_new_horizon_capacity_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_capacity_history_schedule` | `0 10 * * 1` | `Asia/Shanghai` | Monday at 10:00 |
| `apac_new_horizon_lead_time_maintenance_daily_schedule` | `15 14 * * 1-5` | `America/New_York` | Weekdays at 14:15 |
| `apac_new_horizon_lead_time_maintenance_history_schedule` | `15 14 * * 1-5` | `America/New_York` | Weekdays at 14:15 |
| `apac_new_horizon_parts_oos_weekly_10686_daily_schedule` | `15 14 * * *` | `America/New_York` | Daily at 14:15 |
| `apac_new_horizon_parts_oos_weekly_10686_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_321_truck_details_daily_schedule` | `15 14 * * *` | `America/New_York` | Daily at 14:15 |
| `apac_new_horizon_321_truck_details_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_coe_org_maintenance_sf_version_daily_schedule` | `15 14 * * *` | `America/New_York` | Daily at 14:15 |
| `apac_new_horizon_coe_org_maintenance_sf_version_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_001_item_file_17_1_daily_schedule` | `15 14 * * *` | `America/New_York` | Daily at 14:15 |
| `apac_new_horizon_001_item_file_17_1_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_002_2_item_safety_stock_by_month_upload_daily_schedule` | `30 14 * * *` | `America/New_York` | Daily at 14:30 |
| `apac_new_horizon_002_2_item_safety_stock_by_month_upload_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_exp_eta_etd_daily_schedule` | `0 10,17 * * *` | `Asia/Shanghai` | Daily at 10:00 and 17:00 |
| `apac_new_horizon_exp_eta_etd_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_coe_global_inventory_projection_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_coe_global_inventory_projection_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_pos_daily_schedule` | `30 14 * * *` | `America/New_York` | Daily at 14:30 |
| `apac_new_horizon_pos_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_weekly_by_market_wos_coe_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_weekly_by_market_wos_coe_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_weekly_by_market_wos_coe_ddp_daily_schedule` | `0 10,17 * * *` | `Asia/Shanghai` | Daily at 10:00 and 17:00 |
| `apac_new_horizon_weekly_by_market_wos_coe_ddp_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_coe_500_supply_plan_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_coe_500_supply_plan_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_test_3_supplier_projections_coe_daily_schedule` | `30 14 * * *` | `America/New_York` | Daily at 14:30 |
| `apac_new_horizon_test_3_supplier_projections_coe_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_52_week_plan_supply_ops_coe_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_52_week_plan_supply_ops_coe_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_h_d_and_s_review_weekly_27_1_daily_schedule` | `0 12,15 * * *` | `Asia/Shanghai` | Daily at 12:00 and 15:00 |
| `apac_new_horizon_h_d_and_s_review_weekly_27_1_history_schedule` | `0 12,17 * * *` | `Asia/Shanghai` | Daily at 12:00 and 17:00 |
| `apac_new_horizon_coe_version_007_nh_export_open_po_eta_daily_schedule` | `0 10,17 * * *` | `Asia/Shanghai` | Daily at 10:00 and 17:00 |
| `apac_new_horizon_coe_version_007_nh_export_open_po_eta_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_coe_h_d_and_s_monthly_excess_sf_version_history_schedule` | `0 12,17 * * *` | `Asia/Shanghai` | Daily at 12:00 and 17:00 |
| `apac_new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_coe_520_allocation_recomp_vs_override_item_history_schedule` | `0 12,17 * * *` | `Asia/Shanghai` | Daily at 12:00 and 17:00 |
| `apac_new_horizon_coe_pre_exec_month_market_accessory_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_coe_pre_exec_month_market_accessory_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_coe_pre_exec_month_market_model_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_coe_pre_exec_month_market_model_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_coe_item_safety_stock_by_month_daily_schedule` | `30 14 * * *` | `America/New_York` | Daily at 14:30 |
| `apac_new_horizon_coe_item_safety_stock_by_month_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_coe_h_d_and_s_review_monthly_sf_version_history_schedule` | `0 */6 * * 1` | `Asia/Shanghai` | Monday, every 6 hours from 00:00 |
| `apac_new_horizon_coe_horizon_d2c_total_daily_schedule` | `0 14 * * *` | `America/New_York` | Daily at 14:00 |
| `apac_new_horizon_coe_horizon_d2c_total_history_schedule` | `0 */6 * * 2` | `Asia/Shanghai` | Tuesday, every 6 hours from 00:00 |

---

## Operational Runbook

### Typical run logs to verify

1. Stage identity logs with config and paths
2. Eligibility logs (weekday, history_start_date, age)
3. Upload selection logs (`To upload: X (Y already uploaded)`)
4. Raw->processed pending count logs
5. Snowflake COPY summary logs with the full `database.schema.table` name and rows loaded

### Failure behavior

- If SFTP transfer fails for specific files, failed-subset retries run within batch passes
- Reruns skip already uploaded raw files by dedupe prefix scan
- Downstream stages continue to apply incremental guards where applicable

### Expected incremental behavior when `full_refresh=False`

1. Raw stage uploads only files not already present under dedupe prefix
2. Processed stage handles only raw keys not already processed
3. Load stage skips files already loaded to Snowflake table by `file_name`

---

## Code Pointers

- Asset wrappers: `assets/new_horizon/*.py`
- Pipeline factory: `resources/new_horizon_pipeline.py`
- Raw stage: `resources/new_horizon_raw.py`
- Processed stage: `resources/new_horizon_processed.py`
- Load stage: `resources/new_horizon_load.py`
- Config map: `new_horizon_constant.py`
- Job/schedule wiring: `definitions.py`
