# MG Extension

Dagster pipeline that loads the Manning Gottlieb Extension media marketing export from S3 into Snowflake.

---

## Overview

The asset loads the latest Manning Gottlieb Extension Excel file from S3 into Snowflake. Each run replaces the target table.

It reads the worksheet `Sheet`. The header is on row 1. It normalizes the column names.

It loads the columns that the file has. It warns when the file is stale.

### Data Sources

| Pipeline | Source | S3 Location | Description |
|----------|--------|-------------|-------------|
| MG Extension | S3 (SFTP bucket) | `s3://sftp-us-east-1-007705616933/mguser/` | Manning Gottlieb (MG) Extension report (Excel, sheet `Sheet`, header row 1) |

The asset selects the latest file whose name matches `^Data-Share-Extension-MGxSN-NA-20250101-\d{8}\.xlsx$`.

The name holds a start date and an export date, both `YYYYMMDD`. The asset picks the file with the latest export date.

### Source File Cadence

The S3 object timestamps confirm these facts as of 2026-11-23.

- MG sends one Excel file each day. The export runs in UTC.
- As of 2026-11-23, MG sends the file through Adverity. The export tool can change.
- The files for 2026-11-19 to 2026-11-23 landed between 09:13 and 09:18 UTC, weekend included. The S3 timestamps show only five daily drops so far.
- The pipeline runs at 10:00 UTC. The margin after the latest observed drop is 42 minutes.
- UTC has no clock change, so the margin does not move with daylight saving time.
- Each file is a full snapshot from 2025-01-01. Its last data date is the day before the drop.
- A late or missing drop reprocesses the previous file, because the latest export date wins.
- The run logs a warning when the file is more than 12 hours old. The warning asks you to verify the drop time and the job schedule.
- The load continues after the warning.
- The run records the file age in the `file_age_hours` metadata.
- Each run replaces the table, so the table holds no load history. Use the S3 timestamps to check the cadence.

```bash
aws s3api list-objects-v2 --bucket sftp-us-east-1-007705616933 --prefix mguser/Data-Share-Extension-MGxSN-NA-20250101- --query 'Contents[].[Key,LastModified]' --output text
```

---

## Architecture

The pipeline has one asset, `mg_extension`. It does the full S3 download, Excel parse, and Snowflake load.

```mermaid
flowchart LR
    subgraph Source
        DROP["MG sends Excel<br/>SFTP S3 bucket"]
    end
    subgraph Load["mg_extension"]
        DL["download latest Excel<br/>from S3"]
        AGE["warn if file older than 12 h"]
        PARSE["parse sheet, normalize cols"]
        STAGE["write_pandas to temp table"]
        SWAP["CRTAS with COPY GRANTS"]
        NOTNULL["ALTER _LOADED_AT SET NOT NULL"]
    end
    DROP --> DL --> AGE --> PARSE --> STAGE --> SWAP --> NOTNULL --> SF[("Snowflake<br/>MEDIA_MARKETING.MANNING_GOTTLIEB_EXTENSION")]
```

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant S3 as S3 (mguser/)
    participant SF as Snowflake (MEDIA_MARKETING)

    DG->>S3: list + download latest .xlsx
    S3-->>DG: Excel bytes
    DG->>S3: read file head (ETag, LastModified; warn if over 12 h)
    DG->>DG: parse sheet, normalize columns
    DG->>SF: write_pandas to temp table
    DG->>SF: CRTAS with COPY GRANTS (full replace)
    DG->>SF: ALTER _LOADED_AT SET NOT NULL
    SF-->>DG: rows loaded
```

---

## Snowflake Tables

All tables live in the `MEDIA_MARKETING` schema.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `MEDIA_MARKETING.MANNING_GOTTLIEB_EXTENSION` | Manning Gottlieb Extension media marketing data | Full replace (CRTAS) |

Schema details:

- The table has the columns of the file and two metadata columns.
- All data columns load as text. A column with no values loads as a number type.
- The pipeline expands symbols with `DEFAULT_SYMBOL_MAP` (for example `$` to `DOLLAR`, `%` to `PERCENT`).
- It then uppercases the names. It replaces non-alphanumeric sequences with `_`. It removes leading and trailing underscores.
- The pipeline drops UNNAMED columns. It keeps named columns that have no values.
- `_RAW_FILENAME` (VARCHAR) holds the S3 URI of the source file.
- `_LOADED_AT` (TIMESTAMP_TZ, NOT NULL) holds the UTC load time.
- The asset fails when normalization produces duplicate column names.
- The pipeline does not check for expected columns. The DBT staging model fails when a column that it reads is missing.
- Each run replaces the table with CRTAS and COPY GRANTS (atomic swap).

---

## Jobs and Schedules

| Job | Schedule (UTC) | Cron | Notes |
|-----|----------------|------|-------|
| `mg_extension_ingest` | 10:00 | `0 10 * * *` | Runs daily. The schedule is `mg_extension_schedule`. The schedule status follows `env_id`. |

---

## Module Structure

```
sharkninja/mg_extension/
|-- __init__.py
|-- _constants.py        # Domain, bucket, file pattern, table, schedule
|-- definitions.py       # Wires asset, job, and schedule into Dagster Definitions
|-- mg_extension.md
|-- assets/
|   |-- __init__.py
|   |-- pipeline.py      # Single asset: S3 download, Excel parse, Snowflake load
```
