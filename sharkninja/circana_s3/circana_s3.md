# Circana S3

Dagster pipeline for ingesting Circana market-share CSV deliveries from S3 into the `CIRCANA` schema in Snowflake.

---

## Overview

This module lists the Circana CSV files in the `sn-prod-circana` S3 bucket, loads each new or changed file into one of four landing tables, and keeps every delivery. Files are matched to a table by level (Brand or Item) and by category (Cookware and Cutlery have their own tables). A `_LOAD_HISTORY` table records the S3 ETag of every loaded file, so a run only downloads files that are new or whose contents changed.

The load follows the `havas_spyne` pattern (pandas parse, `write_pandas` to a staging table, insert into the landing table) rather than a stage + `COPY INTO`, because:

- Circana headers vary between files and categories, so each header is normalised in pandas and missing columns are added to the landing table as `VARCHAR` before the insert.
- Every delivery is appended. Unlike `havas_spyne`, which replaces its table, a reload deletes only the rows of the file being reloaded.

### Data Sources

| Pipeline | Source | S3 Prefixes | File Pattern | Description |
|----------|--------|-------------|--------------|-------------|
| Brand | `s3://sn-prod-circana` | `us/`, `canada/`, `mexico/` | `Brand Level*.csv`, excluding Cookware and Cutlery | Brand-level market share |
| Item | `s3://sn-prod-circana` | `us/`, `canada/`, `mexico/` | `Item Level*.csv`, excluding Cookware and Cutlery | Item-level market share |
| Cookware and Cutlery Brand | `s3://sn-prod-circana` | `us/`, `canada/`, `mexico/` | `Brand Level*.csv`, Cookware and Cutlery only | Brand-level market share |
| Cookware and Cutlery Item | `s3://sn-prod-circana` | `us/`, `canada/`, `mexico/` | `Item Level*.csv`, Cookware and Cutlery only | Item-level market share |

### Source File Cadence

Circana delivers weekly (per the data team). The delivery weekday is not yet confirmed: the dev load history (checked 2026-10-20) predates the weekly feed, so re-run the query below once a few weekly deliveries have landed in production.

- The daily schedule picks up a weekly delivery within a day of it landing; the other runs skip every file because the ETags are unchanged.
- Deliveries observed so far are dated 2026-07-01, 2026-07-07, 2026-07-15 and 2026-08-05 (from the `YYYYMMDD` date in the file name).
- The 2026-07-01 delivery was the initial backfill (9 Brand, 9 Item and 2 files for each Cookware and Cutlery table); later deliveries carried 1 to 4 files per table.
- Deliveries can overlap in the periods they cover. All of them are kept here; downstream staging is responsible for choosing between overlapping deliveries.

Re-run against production to refresh this section:

```sql
select
    table_name,
    regexp_substr(file_source, '\\d{8}') as file_date,
    dayname(try_to_date(regexp_substr(file_source, '\\d{8}'), 'YYYYMMDD')) as file_day,
    count(*) as files
from data_lake.circana._load_history
group by all
order by file_date desc, table_name;
```

---

## Architecture

Each asset performs the full S3 -> Snowflake load. The four assets are independent; they share one job and one schedule.

```mermaid
flowchart LR
    subgraph Load
        circana_brand["circana_brand"]
        circana_item["circana_item"]
        circana_cookware_cutlery_brand["circana_cookware_cutlery_brand"]
        circana_cookware_cutlery_item["circana_cookware_cutlery_item"]
    end
```

```mermaid
flowchart LR
    s3["S3 sn-prod-circana (us/, canada/, mexico/)"] --> list["List files and ETags, filter by level and category"]
    list --> history{"ETag in _LOAD_HISTORY?"}
    history -- "unchanged" --> skip["Skip"]
    history -- "new or changed" --> parse["Download and parse CSV (normalise headers)"]
    parse --> staging["write_pandas to staging table"]
    staging --> align["Create table or add missing VARCHAR columns"]
    align --> load["Transaction: DELETE rows for this file, INSERT, MERGE _LOAD_HISTORY on s3_key + table_name"]
```

---

## Snowflake Tables

All tables live in the `CIRCANA` schema.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `CIRCANA.CIRCANA_BRAND` | Brand-level rows, excluding Cookware and Cutlery | Append per delivery; a changed file replaces its own rows |
| `CIRCANA.CIRCANA_ITEM` | Item-level rows, excluding Cookware and Cutlery | Append per delivery; a changed file replaces its own rows |
| `CIRCANA.CIRCANA_COOKWARE_CUTLERY_BRAND` | Cookware and Cutlery brand-level rows | Append per delivery; a changed file replaces its own rows |
| `CIRCANA.CIRCANA_COOKWARE_CUTLERY_ITEM` | Cookware and Cutlery item-level rows | Append per delivery; a changed file replaces its own rows |
| `CIRCANA._LOAD_HISTORY` | Last loaded ETag per S3 key and table | MERGE on `s3_key` + `table_name` |

Schema details:

- Data columns are loaded as `VARCHAR`; headers are normalised to uppercase alphanumerics with underscores.
- Only empty cells load as `NULL`. Values such as `None`, `N/A` and `NA` are real Circana labels (e.g. `BLADE_COATING = 'None'`) and are kept as text.
- Every landing row carries `_RAW_FILENAME` (full S3 path), `_FILE_SOURCE` (file name) and `_LOADED_AT` (`TIMESTAMP_TZ NOT NULL`).
- The delete, insert and history update for a file run in one transaction, so a failed file leaves no partial rows.

---

## Jobs and Schedules

| Job | Schedule (UTC) | Cron | Notes |
|-----|---------------|------|-------|
| `circana_s3_ingest` | 10:00 (11:00 in winter) | `0 6 * * *` in `America/New_York` | Schedule `circana_s3_schedule`, daily at 06:00 New York time; unchanged files are skipped, so daily runs are cheap |

---

## Module Structure

```
sharkninja/circana_s3/
|-- __init__.py
|-- _constants.py       # Bucket, prefixes, file patterns, table names, schedule
|-- _snowflake.py       # Snowflake client running the sql/ scripts
|-- circana_s3.md
|-- definitions.py      # Wires assets, job and schedule
|-- assets/
|   |-- __init__.py
|   |-- pipeline.py     # Four assets, S3 listing, CSV parsing, load loop
|-- sql/
|   |-- .sqlfluff
|   |-- add_varchar_column.sql
|   |-- count_tables.sql
|   |-- create_history_table.sql
|   |-- create_table_from_staging.sql
|   |-- load_file.sql
|   |-- select_column_names.sql
|   |-- select_loaded_etags.sql
```
