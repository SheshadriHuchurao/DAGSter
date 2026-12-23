# Havas Spyne

Dagster pipeline for ingesting Havas Spyne media spend data from S3 CSV files into the `MEDIA_MARKETING` schema in Snowflake.

---

## Overview

This module picks up the latest Havas Spyne CSV export from an S3 bucket (originally dropped via SFTP by Havas), normalizes column names, and atomically loads the data into Snowflake using a temporary-table staging pattern with `CREATE OR REPLACE TABLE ... COPY GRANTS`. The table is fully replaced on each run.

### Data Sources

| Pipeline | Source | S3 Location | Description |
|----------|--------|-------------|-------------|
| Havas Spyne | S3 bucket (SFTP drop) | `s3://sftp-us-east-1-007705616933/havas/To_SharkNinja/` | CSV files matching `^spyne_shark_ninja_export_.+\.csv$` |

### Source File Cadence

- Havas drops a CSV file daily at ~07:01 UTC on a fixed-UTC cron (no DST shift observed across Jun-Sep 2026, verified from S3 object timestamps on 2026-09-30).
- Files arrive seven days a week; occasional late outliers observed (e.g. 13:13 UTC, 13:34 UTC). A late file is superseded by the next day's normal drop, which has a newer filename and wins the sort.
- The pipeline runs at 04:30 ET (08:30 UTC in EDT / 09:30 UTC in EST).
- The margin after the normal drop is 28–89 min, depending on the EU/US clock-change gap.
- Each file contains a cumulative data set spanning multiple months; the table is fully replaced on each run.
- The pipeline picks the latest file by name sort order, so a late or missing drop simply reprocesses the previous day's file.

---

## Architecture

The single asset performs the full S3 download, CSV parse, and Snowflake load in one step.

```mermaid
flowchart LR
    subgraph Source
        DROP["Havas SFTP drop<br/>CSV on S3"]
    end
    subgraph Extract
        DL["havas_spyne<br/>download latest CSV from S3"]
    end
    subgraph Load
        SF_LOAD["write_pandas_to_temp_table<br/>then CRTAS into final table"]
    end

    DROP --> DL --> SF_LOAD --> SF[("Snowflake<br/>MEDIA_MARKETING.HAVAS_SPYNE")]
```

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant S3 as S3 (havas/To_SharkNinja/)
    participant SF as Snowflake (MEDIA_MARKETING.HAVAS_SPYNE)

    DG->>S3: find latest file matching pattern
    S3-->>DG: CSV bytes + ETag
    DG->>DG: parse CSV, normalize columns, drop nulls
    DG->>SF: write_pandas to _STG_HAVAS_SPYNE
    DG->>SF: CREATE OR REPLACE TABLE HAVAS_SPYNE COPY GRANTS AS SELECT FROM staging
    DG->>SF: ALTER COLUMN _LOADED_AT SET NOT NULL
    SF-->>DG: rows loaded
```

Each run:

1. Scans the S3 prefix for the latest file matching the name pattern.
2. Downloads the CSV and records its S3 key and ETag.
3. Parses the CSV with `dtype=str, keep_default_na=True`; normalizes column names (strip, expand symbols via `DEFAULT_SYMBOL_MAP`, then uppercase and replace remaining non-alphanumeric characters with underscores); drops unnamed columns and all-null rows; all-null named columns are preserved.
4. Appends `_RAW_FILENAME` (source S3 URI) and `_LOADED_AT` (UTC timestamp) metadata columns.
5. Validates the DataFrame (no duplicate columns after normalization).
6. Uses `write_pandas` to load into a temporary staging table `_STG_HAVAS_SPYNE`.
7. Executes `CREATE OR REPLACE TABLE ... COPY GRANTS AS SELECT * FROM <staging>` to atomically swap the final table contents.
8. Sets `_LOADED_AT` as `NOT NULL` on the final table.

---

## Snowflake Tables

All tables live in the `MEDIA_MARKETING` schema.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `MEDIA_MARKETING.HAVAS_SPYNE` | Havas Spyne media spend data | Full replace (CRTAS) |

Schema details:

- All data columns are ingested as `VARCHAR` (read with `dtype=str`).
- Two metadata columns are added on every row: `_RAW_FILENAME` (source S3 URI) and `_LOADED_AT` (UTC timestamp, NOT NULL).
- The table is fully replaced on each successful run via `CREATE OR REPLACE TABLE ... COPY GRANTS`.

---

## Jobs and Schedules

| Job | Schedule (ET) | Cron | Timezone | Notes |
|-----|----------------|------|----------|-------|
| `havas_spyne_ingest` | Daily at 04:30 ET | `30 4 * * *` | America/New_York | Full table replacement each run |

The schedule respects `env_id.default_schedule_status` (STOPPED in DEV, RUNNING in STG/PROD).

---

## Module Structure

```
sharkninja/havas_spyne/
|-- __init__.py
|-- _constants.py        # Domain name, S3 bucket/prefix, file pattern, schema/table, cron
|-- definitions.py       # Wires assets, jobs, and schedules
|-- havas_spyne.md
|-- assets/
|   |-- __init__.py
|   |-- pipeline.py      # Single asset: S3 download, CSV parse, Snowflake load
```
