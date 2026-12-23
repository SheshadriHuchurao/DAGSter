# Manning Gottlieb Extension

Dagster pipeline for ingesting Manning Gottlieb Excel drops from S3 into Snowflake through a dlt-backed asset.

---

## Overview

This module watches the shared S3 landing bucket for Manning Gottlieb extension files, selects the most recent matching Excel workbook, and loads the parsed rows into the `SFTP_US_EAST_1` Snowflake dataset. The asset is dlt-driven, so the ingestion path is file discovery in S3, workbook parsing with pandas, and a final Snowflake load through the shared Dagster dlt resource.

### Data Sources

| Pipeline | Source | Target | Description |
|----------|--------|--------|-------------|
| Manning Gottlieb extension | Shared S3 landing bucket | Snowflake `SFTP_US_EAST_1` dataset | Excel workbook drop picked by filename pattern, parsed from the `Data Source` sheet, and loaded as the `MANNING_GOTTLIEB_EXTENSION` table |

### Source File Cadence

- The code does not define a fixed publish cadence such as daily, weekly, or monthly.
- The sensor looks for matching filenames under the Manning Gottlieb S3 prefix, prefers a file whose name matches the previous day, and otherwise falls back to the latest matching file.
- I could not verify an upstream drop rhythm from the code alone, so no cadence claim is made here.

---

## Architecture

The module has one asset chain, controlled by one sensor and one asset job:

```
S3 landing bucket
        |
        v
     sensor checks prefix and selects the latest matching Excel file
        |
        v
manning_gottlieb_extension_assets
        |
        v
dlt source -> Excel workbook -> pandas sheet parsing -> dlt load
        |
        v
Snowflake dataset SFTP_US_EAST_1
```

The sensor records the chosen S3 key as the run tag, and the asset uses that key when present so a triggered run can process a specific workbook instead of rediscovering files.

---

## Snowflake Tables

All loaded rows land in a single Snowflake table created by the dlt pipeline.

| Table | Loaded By | Load Mode | Notes |
|-------|-----------|-----------|-------|
| `SFTP_US_EAST_1.MANNING_GOTTLIEB_EXTENSION` | `manning_gottlieb_extension_assets` | dlt replace/load | Data is read from the `Data Source` worksheet, empty workbooks are rejected, and rows are written with the `_raw_filename` field preserved |

The table name is set by the dlt table hint in `assets/main.py`. No additional Snowflake tables, stages, or checkpoints are defined in this module.

---

## Jobs and Schedules

| Job | Selection | Schedule | Cron | Notes |
|-----|-----------|----------|------|-------|
| `manning_gottlieb_extension_job` | `manning_gottlieb_extension_assets` | Sensor-driven | N/A | Triggered by `manning_gottlieb_extension_sensor`, which fires every 4 hours and skips reruns for the same S3 key |

There is no partitioned backfill strategy in this module. The sensor carries the selection logic, so a run is only launched when a new matching file is found.

---

## Module Structure

```
sharkninja/manning_gottlieb_extension/
|-- __init__.py
|-- _constants.py        # Vendor file pattern, S3 bucket URL helper, workbook parsing config
|-- definitions.py       # Dagster job, sensor, and shared dlt resource wiring
|-- manning_gottlieb_extension.md
|-- assets/
|   |-- __init__.py
|   |-- main.py         # dlt source, workbook parsing, and Dagster asset
```
