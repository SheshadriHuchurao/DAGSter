# New Horizons SFTP

Dagster pipeline for ingesting four New Horizons (Oracle) SFTP exports into the `NEW_HORIZONS_SFTP` schema in Snowflake.

---

## Overview

This module pulls four Oracle planning exports from the SharkNinja SFTP site, uploads each as a CSV to S3, and loads them into typed Snowflake tables. Three sources (OPEN_PO, PO_DETAILS, THIRTEEN_WEEK_PLAN) use truncate-and-replace on a legacy hourly cadence. WEEKS_OF_SUPPLY runs once daily at 23:00 Eastern and uses MERGE to retain daily history snapshots. No local disk is used; files are read into memory. The module follows the `sharkninja/haus` layout and uses the repo-standard injected resources (`SnowflakeResource`, `S3Resource`, `sftp.Resource`).

### Data Sources

| Asset | Source file (SFTP) | Format | Snowflake table |
|-------|-------------------|--------|-----------------|
| `nh_sftp_open_po_to_snowflake` | `nh_exp_open_po_eta.txt` | tab | `NEW_HORIZONS_SFTP.OPEN_PO` |
| `nh_sftp_po_details_to_snowflake` | `nh_005_PO_details.csv` | comma | `NEW_HORIZONS_SFTP.NEW_HORIZON_PO_DETAILS_EXPORT` |
| `nh_sftp_thirteen_week_plan_to_snowflake` | `nh_exp_eta_etd.zip` (member `nh_exp_eta_etd.csv`) | tab, zipped | `NEW_HORIZONS_SFTP.THIRTEEN_WEEK_PLAN` |
| `nh_sftp_weeks_of_supply_to_snowflake` | `nh_exp_worksheet_27.zip` (member `nh_exp_worksheet_27.csv`) | tab, zipped | `NEW_HORIZONS_SFTP.WEEKS_OF_SUPPLY` |

---

## Architecture

The four assets are independent; there are no asset-to-asset dependencies.

```mermaid
flowchart LR
    subgraph src["Source: New Horizons SFTP"]
        F1["nh_exp_open_po_eta.txt<br/>tab"]
        F2["nh_005_PO_details.csv<br/>comma"]
        F3["nh_exp_eta_etd.zip<br/>member: nh_exp_eta_etd.csv, tab"]
        F4["nh_exp_worksheet_27.zip<br/>member: nh_exp_worksheet_27.csv, tab"]
    end
    subgraph assets["Assets (group: Oracle)"]
        A1["nh_sftp_open_po_to_snowflake"]
        A2["nh_sftp_po_details_to_snowflake"]
        A3["nh_sftp_thirteen_week_plan_to_snowflake"]
        A4["nh_sftp_weeks_of_supply_to_snowflake"]
    end
    subgraph tgt["Snowflake: NEW_HORIZONS_SFTP"]
        T1[("OPEN_PO")]
        T2[("NEW_HORIZON_PO_DETAILS_EXPORT")]
        T3[("THIRTEEN_WEEK_PLAN")]
        T4[("WEEKS_OF_SUPPLY")]
    end

    F1 --> A1 --> T1
    F2 --> A2 --> T2
    F3 --> A3 --> T3
    F4 --> A4 --> T4
```

Each asset runs the shared flow in `_ingest.run`:

```mermaid
flowchart LR
    FETCH["fetch_dataframe<br/>3 attempts, 30s apart"]
    STAMP["stamp metadata<br/>normalise headers"]
    PUT["put_object to S3<br/>new_horizons_sftp/RUN_ID/KEY.csv"]
    SETUP["create schema<br/>+ CSV file format"]
    STG["CREATE OR REPLACE STAGE<br/>over the run prefix"]
    TBL["ensure_table<br/>CREATE / ADD COLUMN IF NOT EXISTS"]
    LOAD["load strategy"]

    FETCH --> STAMP --> PUT --> SETUP --> STG --> TBL --> LOAD
```

Load strategy per source:

```mermaid
flowchart TB
    subgraph truncate_path["OPEN_PO, PO_DETAILS, THIRTEEN_WEEK_PLAN"]
        TR["TRUNCATE TABLE"] --> CP1["COPY INTO<br/>MATCH_BY_COLUMN_NAME"]
    end
    subgraph merge_path["WEEKS_OF_SUPPLY"]
        BT["COPY INTO batch table"] --> MG["MERGE INTO target<br/>ON DATE in ET + ITEM_CODE + DC_CODE + SALES_DATE"]
    end
```

WEEKS_OF_SUPPLY merge details:
- Merge key: `DATE(CONVERT_TIMEZONE('UTC', 'America/New_York', INGEST_TIMESTAMP))` + `ITEM_CODE` + `DC_CODE` + `SALES_DATE`
- Business-key columns use `EQUAL_NULL` for null-safe comparison
- WHEN MATCHED: full overwrite of all non-key columns
- WHEN NOT MATCHED: insert all columns
- Same-day reruns update in place (idempotent); different-day runs insert new snapshot rows

---

## Snowflake Tables

All tables live in the `NEW_HORIZONS_SFTP` schema. The database comes from the injected `snowflake` resource (not hardcoded).

| Table | Load Mode | Description |
|-------|-----------|-------------|
| `OPEN_PO` | Truncate + COPY | Open purchase orders with ETA/ETD dates |
| `NEW_HORIZON_PO_DETAILS_EXPORT` | Truncate + COPY | PO line-level details |
| `THIRTEEN_WEEK_PLAN` | Truncate + COPY | 13-week supply plan |
| `WEEKS_OF_SUPPLY` | MERGE (upsert) | Weekly supply planning data; retains daily history |

All tables include:
- `INGEST_TIMESTAMP TIMESTAMP_NTZ` - UTC time the row was stamped
- `INGEST_JOB VARCHAR` - always "Dagster"
- `_loaded_at TIMESTAMP_TZ NOT NULL` - repo-standard load-audit column

Data columns are wide `VARCHAR(16777216)` (schema-on-read). New columns from the source file are added automatically via `ADD COLUMN IF NOT EXISTS`.

---

## Jobs and Schedules

| Job | Assets | Schedule | Cron | Timezone |
|-----|--------|----------|------|----------|
| `nh_sftp_ingest` | OPEN_PO, PO_DETAILS, THIRTEEN_WEEK_PLAN | `nh_sftp_schedule` | `55 18,19,20,21,22,23 * * *` | UTC |
| `nh_sftp_weeks_of_supply` | WEEKS_OF_SUPPLY | `nh_sftp_weeks_of_supply_schedule` | `0 23 * * *` | US/Eastern |

Both jobs are named via `utils.define_asset_job` (carrying the `domain` run tag). Default status per `env_id` (stopped in DEV, running in STG/PROD). The `nh_sftp_*` names are deliberately distinct so nothing collides with a standalone New Horizon Daily code location.

---

## Module Structure

```
sharkninja/new_horizons_sftp/
|-- __init__.py
|-- _constants.py            Domain constants + four SourceSpec dataclasses
|-- _sftp.py                 SFTP fetch/parse into a DataFrame
|-- _snowflake.py            BaseClient subclass: ensure table, stage,
|                            truncate+COPY, merge (weeks_of_supply)
|-- _ingest.py               Shared SFTP -> S3 -> Snowflake runner
|-- definitions.py           Assets, jobs, schedules, nh_sftp_resource
|-- assets/
|   |-- __init__.py
|   |-- open_po.py           OPEN_PO asset
|   |-- po_details.py        PO_DETAILS asset
|   |-- thirteen_week_plan.py THIRTEEN_WEEK_PLAN asset
|   |-- weeks_of_supply.py   WEEKS_OF_SUPPLY asset
|-- sql/
|   |-- create_file_format.sql
|   |-- truncate_table.sql
|   |-- copy_into_table.sql
|   |-- merge_weeks_of_supply.sql
```
