# Migrated New Horizon Monthly

Dagster pipeline for ingesting monthly New Horizons SFTP exports into the `NEW_HORIZONS` schema in Snowflake.

---

## Overview

This module pulls two monthly CSV exports from the New Horizons SFTP server, uploads them to S3, and appends them into Snowflake. Tables are created and column-evolved automatically based on the CSV header. A checkpoint table prevents the same staged file from being processed twice.

### Data Sources

| Pipeline | Source | SFTP Path | Description |
|----------|--------|-----------|-------------|
| Item File ABC | New Horizons SFTP | `/NewHorizons/NewHorizons/Export_from_NH/nh_001_itemfile_abc.csv` | Item master / SKU tier data |
| Project Code by SKU | New Horizons SFTP | `/NewHorizons/NewHorizons/Export_from_NH/nh_project_code_by_sku.csv` | Project code mapped to SKU |

---

## Architecture

Each pipeline asset performs the full SFTP -> S3 -> Snowflake load in a single Dagster asset:

```
SFTP CSV --> normalize columns --> S3 upload --> Snowflake stage --> COPY INTO temp --> APPEND into final table
```

Both assets share the same orchestration helpers in `base.py` and `monthly_methods.py`. Each run:

1. Reads the CSV from SFTP and captures the file's posted timestamp.
2. Normalizes column names (uppercase, spaces -> underscores; ITEM File ABC additionally prefixes columns whose names start with a digit with `_`).
3. Uploads a timestamped copy to S3 under a per-source-job folder.
4. Ensures the Snowflake stage, file format, and target table exist; adds new columns to the target table if the CSV introduced them.
5. `COPY INTO` a temp table, then `INSERT` the temp rows into the final table (append-only).
6. Writes the (source_job, sftp_path, file_last_modified) tuple into a checkpoint table so reruns skip already-processed files.

---

## Snowflake Tables

All tables live in the `NEW_HORIZONS` schema.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `NEW_HORIZONS.NH_001_ITEMFILE_ABC` | Item master / SKU tier rows | Append |
| `NEW_HORIZONS.NH_PROJECT_CODE_BY_SKU` | Project code <-> SKU rows | Append |
| `NEW_HORIZONS.NEW_HORIZON_MONTHLY_FILE_CHECKPOINT` | Records which staged files have been loaded | Append |

Schema details:

- All data columns are created as `VARCHAR(16777216)`.
- Three ingest metadata columns are added on every row: `SFTP_POSTED_DATE`, `INGEST_TIMESTAMP`, `INGEST_JOB`.
- A shared stage `S3_NH_STAGE` and file format `CSV_FORMAT_PARSE_HEADER` are created in the schema on first run.

---

## Jobs and Schedules

| Job | Schedule (UTC) | Cron | Notes |
|-----|---------------|------|-------|
| `new_horizon_monthly` | 17:00, 19:00, 21:00 on the 1st of each month | `0 17,19,21 1 * *` | 12pm / 2pm / 4pm EST on the 1st |

The schedule fires three times on the 1st of every month so that a missed or empty SFTP drop earlier in the day will be retried in subsequent fires. The checkpoint table in Snowflake makes reruns idempotent -- already-loaded files are skipped.

---

## Module Structure

```
sharkninja/migrated_new_horizon_monthly/
|-- __init__.py
|-- base.py              # SFTP -> S3 -> Snowflake orchestration
|-- checkpoint.py        # Per-file checkpoint helpers
|-- constants.py         # Schema, table, S3, and SFTP path constants
|-- definitions.py       # Wires assets and the monthly schedule
|-- migrated_new_horizon_monthly.md
|-- monthly_methods.py   # Monthly-specific config loader and column normalizers
|-- query_utils.py       # SQL templates (CREATE STAGE, COPY INTO, etc.)
|-- utils.py             # Settings, S3 upload, SFTP read, helpers
|-- assets/
|   |-- __init__.py
|   |-- nh_001_itemfile_abc.py
|   |-- nh_project_code_by_sku.py
```
