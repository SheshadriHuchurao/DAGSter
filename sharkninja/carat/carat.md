# Carat Spend

Dagster pipeline for ingesting Carat Spend media data from S3 into Snowflake.

---

## Overview

This module picks up the latest Carat Spend CSV file from an S3 partner bucket, normalizes column names, cleans null rows and columns, and fully replaces the Snowflake target table on every run. Two metadata columns (`_RAW_FILENAME`, `_LOADED_AT`) are appended before loading.

### Data Sources

| Pipeline | Source | S3 Prefix | File Pattern | Description |
|----------|--------|-----------|--------------|-------------|
| Carat Spend | S3 partner bucket | `carat/To_SharkNinja` | `SharkNinja_DataTransfer_*.csv` | Carat media spend data |

### Source File Cadence

- Carat drops a daily CSV at approximately 05:10 UTC on a fixed-UTC cron.
- The pipeline schedule fires at 03:30 ET (07:30 UTC during EDT, 08:30 UTC during EST), which always falls after the daily drop.
- Because the asset picks the latest matching file by name (`find_latest_s3_file_by_name`), a missed or late drop will cause the previous day's file to be re-loaded; the full-replace load mode makes this safe but means the new data will not appear until the next successful drop.
- Verified from S3 object timestamps (2026-09-30).

---

## Architecture

The single `carat_spend` asset performs the entire pipeline in one step: download the latest matching CSV from S3, parse and clean it with pandas, stage it into a Snowflake temp table via `write_pandas_to_temp_table`, then atomically replace the target table using `replace_table_with_copy_grants`.

### Asset-dependency flowchart

```mermaid
flowchart LR
    subgraph Extract
        DL["carat_spend<br/>download latest CSV from S3"]
    end
    subgraph Load
        STG["write_pandas_to_temp_table<br/>stage into _STG_CARAT_SPEND"]
    end
    subgraph Replace
        SWAP["replace_table_with_copy_grants<br/>atomic full replace"]
    end

    S3[("S3<br/>carat/To_SharkNinja")] --> DL --> STG --> SWAP --> SF[("Snowflake<br/>MEDIA_MARKETING.CARAT_SPEND")]
```

### Source to Snowflake data-flow

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant S3 as S3 partner bucket
    participant SF as Snowflake MEDIA_MARKETING

    DG->>S3: find latest file matching SharkNinja_DataTransfer_*.csv
    S3-->>DG: CSV bytes + ETag
    Note over DG: normalize columns, drop nulls, add _RAW_FILENAME + _LOADED_AT
    DG->>SF: write_pandas_to_temp_table into _STG_CARAT_SPEND
    DG->>SF: replace_table_with_copy_grants CARAT_SPEND from _STG_CARAT_SPEND
    DG->>SF: ALTER COLUMN _LOADED_AT SET NOT NULL
    SF-->>DG: rows loaded
```

---

## Snowflake Tables

All tables live in the `MEDIA_MARKETING` schema.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `MEDIA_MARKETING.CARAT_SPEND` | Carat media spend data | Full replace |

Schema details:

- All CSV columns are read as strings and normalized (non-alphanumeric characters replaced per `DEFAULT_SYMBOL_MAP`).
- Unnamed columns (`UNNAMED_*`) are dropped during parsing; all-null named columns are preserved.
- `_RAW_FILENAME VARCHAR` - S3 URI of the source file.
- `_LOADED_AT TIMESTAMP_TZ NOT NULL` - UTC timestamp of the load.
- A staging table `_STG_CARAT_SPEND` is used transiently during each load and swapped into the final table atomically.

---

## Jobs and Schedules

| Job | Schedule (ET) | Cron | Timezone | Notes |
|-----|----------|------|----------|-------|
| `carat_ingest` | 03:30 ET daily | `30 3 * * *` | America/New_York | Full table replace each run |

The schedule name is `carat_schedule`. `default_status` is controlled by `env_id.default_schedule_status` (STOPPED in DEV, RUNNING in STG/PROD).

---

## Module Structure

```
sharkninja/carat/
|-- __init__.py
|-- _constants.py       # Domain, S3 prefix, file pattern, schema/table, cron
|-- definitions.py      # Wires asset, job, and daily schedule
|-- carat.md
|-- assets/
|   |-- __init__.py
|   |-- pipeline.py     # carat_spend asset + S3 download and CSV parsing helpers
```
