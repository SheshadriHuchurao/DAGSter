# OMD Media

Dagster pipeline for ingesting OMD media spend data from S3 into the `MEDIA_MARKETING.OMD` table in Snowflake.

---

## Overview

This module picks up OMD CSV exports that land in an S3 bucket, parses and normalizes them with Pandas, and full-replaces the Snowflake target table on every run. Column names are sanitized (non-alphanumeric characters replaced via `DEFAULT_SYMBOL_MAP`), unnamed columns and all-null rows are dropped, all-null named columns are preserved, and two metadata columns (`_RAW_FILENAME`, `_LOADED_AT`) are appended before loading.

### Data Sources

| Pipeline | Source | S3 Prefix | File Pattern | Description |
|----------|--------|-----------|--------------|-------------|
| OMD Media | S3 (SFTP bucket) | `omd/To_SharkNinja` | `mrt_export__sharkninja_digital_full_*_1.csv` | OMD media spend data |

### Source File Cadence

- OMD sends one CSV each day. Through 24 Oct 2026, it arrived at about 06:15 UTC (02:15 EDT).
- From 25 Oct 2026, after the European clock change, it arrived at about 07:15 UTC (03:15 EDT).
- The observed change indicates that the delivery time follows European time.
- S3 timestamps cover 14–27 Oct 2026. One file arrived late on 15 Oct at 10:42 ET.
- The Dagster schedule fires at 04:00 ET, which is 08:00 UTC during EDT and 09:00 UTC during EST. That gives 45–105 min margin after the normal drop, depending on the EU/US clock-change gap (about 8–28 Mar and 25–31 Oct, when the drop is at 03:15 ET).
- The pipeline calls `find_latest_s3_file_by_name` and picks the latest available file.
- Verification date: 2026-10-27.

---

## Architecture

The module contains a single asset that downloads the latest CSV from S3, normalizes columns with Pandas, stages via `write_pandas_to_temp_table`, and atomically replaces the target table using `replace_table_with_copy_grants` (CREATE OR REPLACE TABLE ... COPY GRANTS).

```mermaid
flowchart LR
    subgraph Source
        DROP["OMD daily CSV drop<br/>omd/To_SharkNinja/"]
    end
    subgraph Load["Load (full replace)"]
        ASSET["omd_media<br/>download, parse, normalize,<br/>stage, replace table"]
    end

    DROP --> ASSET --> SF[("Snowflake<br/>MEDIA_MARKETING.OMD")]
```

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant S3 as S3 (omd/To_SharkNinja/)
    participant SF as Snowflake (MEDIA_MARKETING)

    DG->>S3: find_latest_s3_file_by_name
    S3-->>DG: latest CSV key + ETag
    DG->>S3: download CSV bytes
    S3-->>DG: CSV bytes
    Note over DG: parse CSV, normalize columns,<br/>drop nulls, add metadata cols
    DG->>SF: ensure_schema MEDIA_MARKETING
    DG->>SF: write_pandas_to_temp_table (_STG_OMD)
    DG->>SF: replace_table_with_copy_grants (OMD)
    DG->>SF: ALTER COLUMN _LOADED_AT SET NOT NULL
    SF-->>DG: rows loaded
```

---

## Snowflake Tables

All tables live in the `MEDIA_MARKETING` schema.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `MEDIA_MARKETING.OMD` | OMD media spend data | Full replace |
| `MEDIA_MARKETING._STG_OMD` | Temporary staging table (created and swapped each run) | Transient |

Schema details:

- All data columns are loaded as strings from the CSV (`dtype=str`).
- `_RAW_FILENAME` records the S3 URI of the source file.
- `_LOADED_AT` is a UTC timestamp set at load time; the column is altered to `NOT NULL` after the table swap.

---

## Jobs and Schedules

| Job | Schedule (ET) | Cron | Timezone | Notes |
|-----|--------------|------|----------|-------|
| `omd_media_ingest` | 04:00 daily | `0 4 * * *` | America/New_York | Full replace of the OMD table |

---

## Module Structure

```
sharkninja/omd_media/
|-- __init__.py
|-- _constants.py       # Domain name, S3 prefix, file pattern, schema/table, cron
|-- definitions.py      # Wires asset, job, and schedule
|-- omd_media.md
|-- assets/
|   |-- __init__.py
|   |-- pipeline.py     # Single asset: download from S3, parse CSV, load to Snowflake
```
