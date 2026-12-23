# APAC Supply Chain

Dagster pipeline suite for ingesting APAC supply-chain datasets from SharePoint and SFTP into Snowflake.

---

## Overview

This module orchestrates multiple APAC data pipelines that follow a common ingestion pattern: source extract -> S3 staging -> Snowflake load. Most pipelines ingest Excel or CSV drops from SharePoint folders; PO/SO and SRM Container ingest from SFTP drops. The module centralizes reusable utilities for file handling, schema normalization, S3 pathing, and Snowflake stage and load operations.

### Data Sources

| Pipeline | Source | Landing Path | Snowflake Target |
|----------|--------|--------------|------------------|
| CAT Cost Tracker | SharePoint | `apac_supply_chain/cat_report_cost_tracker` | `CAT_SOURCE_ALL` |
| CAT Unified | SharePoint | `apac_supply_chain/cat_report_cost_tracker` | `CAT_SOURCE_ALL` |
| CBOM | SharePoint | `apac_supply_chain/cbom` | `cbom_detail` |
| Tariff Daily | SharePoint | `apac_supply_chain/tariff` | `TARIFF_<sheet_name>` |
| Tariff History | SharePoint | `apac_supply_chain/tariff_history` | `tariff_history` |
| Tariff Forced Labor Daily | SharePoint | `apac_supply_chain/tariff_forced_labor/daily` | `TARIFF_FORCED_LABOR_<sheet_name>` |
| Tariff Forced Labor History | SharePoint | `apac_supply_chain/tariff_forced_labor/history` | `tariff_forced_labor_history` |
| Supplier Mapping | SFTP | `apac_supply_chain/suoplier_mapping` | `supplier_mapping` |
| Sub Category | SharePoint | `apac_supply_chain/sub_category` | `sub_category` |
| FPO History | SharePoint | `apac_supply_chain/fpo/history` | `fpo_history` |
| FPO Daily | SharePoint | `apac_supply_chain/fpo/daily_file` | `fpo_daily_records` |
| FPO Weekly | SharePoint | `apac_supply_chain/fpo/weekly_file` | `fpo_weekly_records` |
| Project Tracker | SharePoint | `apac_supply_chain/centralized_project_tracker` | `centralized_project_tracker` |
| PO/SO Summary | SFTP | `apac_supply_chain/po_so` | `po_so_summary_table` |
| SRM Container Loading | SFTP | `apac_supply_chain/srm_container` | `srm_container_loading` |
| TMS Tooling List | SFTP (`ftp.sharkninjachina.com:22`, `/TMS_SF`) | `apac_supply_chain/tms_tooling_list/daily` | `TMS_TOOLING_LIST_<file_group>_DAILY` |
| VAVE Framework | SharePoint | `apac_supply_chain/vave/<tracker>` | `vave_<tracker>` |

### Source File Cadence

- All cadence behavior is configured by schedules in module definitions and by upstream file publication patterns.
- TMS source file cadence has not been verified against Snowflake load records.
- This documentation pass did not run warehouse verification queries, so weekday-specific drop behavior and lag metrics are not asserted here.
- For operational validation, use row-count monotonic checks and max business-date checks per target table after each scheduled run.

### LightSource Runbook

- For LightSource item and supplier incident triage, see `lightsource_workflow.md` in this module.
- Use this runbook for architecture, state-table behavior, and 3 a.m. troubleshooting steps.

---

## Architecture

The module is composed of multiple independent asset chains, each wired into its own job and schedule.

```
CAT:                cat_sharepoint_to_s3 -> cat_s3_to_snowflake
CAT Unified:        cat_sharepoint_to_s3_unified -> cat_s3_to_snowflake_unified
CBOM:               cbom_sharepoint_to_s3 -> cbom_s3_to_snowflake
Tariff Daily:       tariff_sharepoint_to_s3 -> tariff_s3_to_snowflake
Tariff History:     tariff_history_sharepoint_to_s3 -> tariff_history_s3_to_snowflake
Tariff FL Daily:    tariff_forced_labor_sharepoint_to_s3 -> tariff_forced_labor_s3_to_snowflake
Tariff FL History:  tariff_forced_labor_history_sharepoint_to_s3 -> tariff_forced_labor_history_s3_to_snowflake
Supplier Mapping:   sm_sftp_to_s3 -> sm_s3_to_snowflake
Sub Category:       sub_cat_sharepoint_to_s3 -> sub_cat_s3_to_snowflake
FPO History:        fpo_sharepoint_to_s3 -> fpo_s3_to_snowflake
FPO Daily:          fpo_daily_sharepoint_to_s3 -> fpo_daily_s3_to_snowflake
FPO Weekly:         fpo_weekly_sharepoint_to_s3 -> fpo_weekly_s3_to_snowflake
Project Tracker:    project_tracker_sharepoint_to_s3 -> project_tracker_s3_to_snowflake
PO/SO Summary:      po_so_sftp_to_s3_raw -> po_so_raw_to_processed -> po_so_s3_to_snowflake
SRM Container:      srm_container_sftp_to_s3_raw -> srm_container_raw_to_processed -> srm_container_s3_to_snowflake
TMS Tooling List: tms_tooling_list_daily_load
VAVE Framework:     vave_sharepoint_to_s3 -> vave_s3_to_snowflake
```

Common processing pattern per chain:

1. Read source files from SharePoint or SFTP.
2. Normalize and clean dataframes.
3. Write standardized CSV files to S3 date folders.
4. Create or refresh Snowflake stage and file formats.
5. Infer or apply schema and load into destination tables using `COPY INTO`.

### TMS Tooling List Data Flow

The TMS asset skips the first four workbook rows. It reads the next row as the CSV header.
The `tms_tooling_list_daily_load` asset runs this data flow.

```mermaid
flowchart LR
    tms_asset["tms_tooling_list_daily_load"]
    tms_sftp["SFTP /TMS_SF"]
    raw_s3["S3 raw XLSX gzip"]
    processed_s3["S3 processed CSV"]
    snowflake["Snowflake landing table"]
    tms_sftp --> raw_s3 --> processed_s3 --> snowflake
```

---

## Snowflake Tables

The module writes to `APAC_SNOWFLAKE_DATABASE.APAC_SNOWFLAKE_SCHEMA` using per-pipeline stages and table names.

| Pipeline | Stage | Table Strategy |
|----------|-------|----------------|
| CAT / CAT Unified | `cat_report_cost_tracker_stage` | Single consolidated table (`CAT_SOURCE_ALL`) |
| CBOM | `cbom_stage` | Single table (`cbom_detail`) |
| Tariff Daily | `tariff_stage` | One table per sanitized sheet (`TARIFF_<sheet>`) |
| Tariff History | `tariff_history_stage` | Single table (`tariff_history`) |
| Tariff Forced Labor Daily | `tariff_forced_labor_daily_stage` | One table per sanitized sheet (`TARIFF_FORCED_LABOR_<sheet>`) |
| Tariff Forced Labor History | `tariff_forced_labor_history_stage` | Single table (`tariff_forced_labor_history`) |
| Supplier Mapping | `supplier_mapping_stage` | Single table (`supplier_mapping`) |
| Sub Category | `sub_category_stage` | Single table (`sub_category`) |
| FPO History | `fpo_history_stage` | Single table (`fpo_history`) |
| FPO Daily | `fpo_daily_stage` | Single table (`fpo_daily_records`) |
| FPO Weekly | `fpo_weekly_stage` | Single table (`fpo_weekly_records`) |
| Project Tracker | `centralized_project_tracker_stage` | Single table (`centralized_project_tracker`) |
| PO/SO Summary | `po_so_stage` | Single table (`po_so_summary_table`) |
| SRM Container Loading | `srm_container_stage` | Single table (`srm_container_loading`) |
| TMS Tooling List | `tms_tooling_list_daily_stage` | File-group table (`TMS_TOOLING_LIST_<file_group>_DAILY`) |
| VAVE Framework | Per-config dynamic stage usage | Multiple tables (`vave_<tracker>`) |

---

## Jobs and Schedules

The scheduled jobs in this table use `Asia/Shanghai`.

The updated New Horizon refreshes run once daily at 14:00 or 14:30 in `America/New_York`.
The [New Horizon schedule matrix](new_horizon_workflow.md#schedule-matrix) lists the time zone for each schedule.
The LightSource CBOM schedule also uses `America/New_York`.

| Job | Selected Assets | Schedule (UTC) | Cron (Asia/Shanghai) |
|-----|------------------|----------------|----------------------|
| `apac_cat_refresh_job` | `cat_sharepoint_to_s3`, `cat_s3_to_snowflake` | hourly (:00) | `0 * * * *` |
| `apac_cat_unified_refresh_job` | `cat_sharepoint_to_s3_unified`, `cat_s3_to_snowflake_unified` | hourly (:00) | `0 * * * *` |
| `apac_cbom_refresh_job` | `cbom_sharepoint_to_s3`, `cbom_s3_to_snowflake` | 14:00 daily | `0 22 * * *` |
| `apac_all_assets_job` | all APAC asset chains (batch selection in definitions) | on-demand only | no schedule |
| `apac_tariff_daily_refresh_job` | `tariff_sharepoint_to_s3`, `tariff_s3_to_snowflake` | 14:00 daily | `0 22 * * *` |
| `apac_tariff_forced_labor_daily_refresh_job` | `tariff_forced_labor_sharepoint_to_s3`, `tariff_forced_labor_s3_to_snowflake` | 14:00 daily | `0 22 * * *` |
| `apac_tariff_forced_labor_history_refresh_job` | `tariff_forced_labor_history_sharepoint_to_s3`, `tariff_forced_labor_history_s3_to_snowflake` | 02:00 Monday | `0 10 * * 1` |
| `apac_tariff_history_refresh_job` | `tariff_history_sharepoint_to_s3`, `tariff_history_s3_to_snowflake` | 02:00 Monday | `0 10 * * 1` |
| `apac_supplier_mapping_refresh_job` | `sm_sftp_to_s3`, `sm_s3_to_snowflake` | 14:00 daily | `0 22 * * *` |
| `apac_sub_category_refresh_job` | `sub_cat_sharepoint_to_s3`, `sub_cat_s3_to_snowflake` | 14:00 daily | `0 22 * * *` |
| `apac_fpo_history_refresh_job` | `fpo_sharepoint_to_s3`, `fpo_s3_to_snowflake` | 23:30 Daily | `30 23 * * *` |
| `apac_all_project_tracker_refresh_job` | `project_tracker_sharepoint_to_s3`, `project_tracker_s3_to_snowflake` | 14:00 daily | `0 22 * * *` |
| `apac_fpo_daily_refresh_job` | `fpo_daily_sharepoint_to_s3`, `fpo_daily_s3_to_snowflake` | 14:00 daily | `0 22 * * *` |
| `apac_fpo_weekly_refresh_job` | `fpo_weekly_sharepoint_to_s3`, `fpo_weekly_s3_to_snowflake` | 17:00 Friday | `0 1 * * 6` |
| `apac_po_so_refresh_job` | `po_so_sftp_to_s3_raw`, `po_so_raw_to_processed`, `po_so_s3_to_snowflake` | 00:30 and 06:30 daily | `30 8,14 * * *` |
| `apac_srm_container_refresh_job` | `srm_container_sftp_to_s3_raw`, `srm_container_raw_to_processed`, `srm_container_s3_to_snowflake` | 02:00 daily | `0 10 * * *` |
| `apac_tms_tooling_list_daily_job` | `tms_tooling_list_daily_load` | 06:00 UTC daily (14:00 Asia/Shanghai) | `0 14 * * *` |
| `apac_vave_refresh_job` | `vave_sharepoint_to_s3`, `vave_s3_to_snowflake` | hourly (:00) | `0 * * * *` |

---

## Module Structure

```
sharkninja/apac_supply_chain/
|-- __init__.py
|-- constants.py
|-- definitions.py
|-- apac_supply_chain.md
|-- assets/
|   |-- __init__.py
|   |-- apac_cat_source.py
|   |-- apac_cat_source_unified.py
|   |-- cbom.py
|   |-- fpo_daily.py
|   |-- fpo_history.py
|   |-- fpo_weekly.py
|   |-- po_so.py
|   |-- project_tracker.py
|   |-- srm_container.py
|   |-- sub_category.py
|   |-- supplier_mapping.py
|   |-- tariff.py
|   |-- tariff_forced_labor.py
|   |-- tms_tooling_list.py
|   |-- vave_framework.py
|-- resources/
|   |-- __init__.py
|   |-- etl.py
|   |-- utils.py
```

---

## API Details

This module primarily integrates with file-centric platforms (SharePoint document libraries, SFTP servers, and S3) rather than a single external REST API product with endpoint-level contracts.

### Authentication

- SharePoint access is handled via application credentials configured in shared resources.
- SFTP access is handled via dedicated SFTP resources used by PO/SO and SRM container pipelines.
- TMS SFTP access uses `TMS_SFTP_USERNAME` and `TMS_SFTP_PASSWORD`.
- Dagster Cloud has both variables for PROD and non-PROD.
- Snowflake and S3 access are handled by Dagster resource wiring and connector clients.

### Pagination

- SharePoint file discovery and folder listing are performed through client SDK calls and recursive helpers where needed.
- S3 listing for staged file discovery uses paginator-based list operations.

### Rate Limiting and Retry

- SharePoint file and folder reads are wrapped with retry logic for transient HTTP failures.
- Download operations implement transient retry/backoff patterns in shared utility functions.
- SFTP ingestion paths include retry and timeout controls in shared ETL utility code.
