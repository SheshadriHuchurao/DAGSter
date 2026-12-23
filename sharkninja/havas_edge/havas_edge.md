# Havas Edge Spyne

Dagster pipeline for ingesting the Havas Edge Spyne CSV drop from S3 into Snowflake through DLT.

---

## Overview

This module reads the latest matching Spyne Shark CSV from the shared S3 drop, cleans the file into records with Pandas, and loads the result into the `SFTP_US_EAST_1` Snowflake dataset through a single DLT asset.

### Data Sources

| Pipeline | Source | S3 Prefix | File Pattern | Description |
|----------|--------|-----------|--------------|-------------|
| Havas Edge Spyne | Shared S3 drop | `havas/To_SharkNinja` | `spyne_shark_ninja_export_*.csv` | Daily Spyne Shark export for Havas Edge |

### Source File Cadence

- The module comment says the upstream snapshot lands daily at 09:00 Paris time.
- The Dagster schedule is set to 03:30 America/New_York, which is intended to run after the drop has landed in S3.
- This cadence is taken from the code comments and schedule definition, not from a separate data audit.

---

## Architecture

The module has one end-to-end asset that handles discovery, cleanup, and loading in a single path:

```
S3 drop --> pick latest matching CSV --> Pandas cleanup --> DLT asset --> Snowflake dataset
```

When no explicit S3 key is passed in run tags, the asset scans the S3 prefix for the latest file matching `spyne_shark_ninja_export_*.csv`.

---

## Snowflake Tables

This module writes to the `SFTP_US_EAST_1` Snowflake dataset through DLT.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `Havas_edge_spyne` | Normalized Spyne Shark rows from the Havas Edge S3 drop | Replace |

Schema and load notes:

- The asset is configured with `table_name="Havas_edge_spyne"`.
- Each loaded row includes the source filename in `_raw_filename`.
- DLT manages the Snowflake destination setup and loading behavior.

---

## Jobs and Schedules

| Job | Schedule | Cron | Notes |
|-----|----------|------|-------|
| `havas_edge_spyne_job` | 03:30 America/New_York | `30 3 * * *` | Runs after the upstream daily drop is expected to arrive |

The schedule is defined directly in `definitions.py` and uses the `havas_edge_spyne_job` asset selection.

---

## Module Structure

```
sharkninja/havas_edge/
|-- __init__.py
|-- _constants.py         # Shared bucket-path and vendor configuration
|-- definitions.py        # Dagster job, schedule, and resources
|-- havas_edge.md
|-- assets/
|   |-- __init__.py
|   |-- main.py           # DLT source, asset, and file cleanup logic
```