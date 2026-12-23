# Verint

Dagster pipeline for loading Verint survey response CSVs from S3 into the `verint` schema in Snowflake.

---

## Overview

This module loads Verint customer survey response files that are dropped via SFTP into S3. A single asset (re)creates the target Snowflake table, (re)creates an external stage pointing at the S3 prefix, and runs `COPY INTO` to load every CSV the stage sees. The load is a full replace on each run. The table is created with `CREATE OR REPLACE` and re-populated from whatever files are currently in the S3 prefix.

### Data Sources

| Pipeline | Source | S3 Location | Description |
|----------|--------|-------------|-------------|
| Verint Survey Responses | S3 (SFTP drop bucket) | `s3://sftp-us-east-1-007705616933/verint/responses/` | Verint customer survey response export CSVs |

### Source File Cadence

- CSVs are only dropped to S3 on weekdays; no files are written over the weekend.
- Each weekday drop reaches data started 0 to 2 days before the drop date. `Started` and `Last Modified` give the same lag, so the rows are fresh responses rather than re-edits.
- Same-day (lag-0) drops occur and are normal; the file is published mid-morning Pacific, so responses started earlier the same morning can be included.
- Weekend response data is not skipped; it appears in the following weekday's drop.
- Sample window: most recent ~4 weeks of `_loaded_at` (verified 2026-05-12). Re-run the query below to re-verify:

```sql
SELECT
    DATE(_loaded_at) AS load_date,
    DAYNAME(_loaded_at) AS load_dow,
    MAX(TRY_TO_TIMESTAMP("Started", 'MM/DD/YYYY HH12:MI:SS AM')) AS latest_started_ts,
    DAYNAME(MAX(TRY_TO_TIMESTAMP("Started", 'MM/DD/YYYY HH12:MI:SS AM'))) AS latest_started_dow,
    MAX(TRY_TO_TIMESTAMP("Last Modified", 'MM/DD/YYYY HH12:MI:SS AM')) AS latest_modified_ts,
    DATEDIFF(day,
             DATE(MAX(TRY_TO_TIMESTAMP("Started", 'MM/DD/YYYY HH12:MI:SS AM'))),
             DATE(_loaded_at)) AS days_lag,
    COUNT(*) AS row_count
FROM data_lake.verint.verint_survey_responses
WHERE _loaded_at >= DATEADD(day, -28, CURRENT_TIMESTAMP())
GROUP BY ALL
ORDER BY DATE(_loaded_at) DESC;
```

A strictly non-decreasing `row_count` across consecutive drop dates is the cheapest "no data lost" check.

---

## Architecture

A single asset performs the full S3 -> Snowflake load:

```
S3 CSV (verint/responses/) --> CREATE OR REPLACE table --> CREATE OR REPLACE external stage --> COPY INTO verint_survey_responses
```

Each run:

1. Switches the Snowflake session to the configured database, creates the `verint` schema if it does not exist, and uses the `DATA_ENG_LARGE` warehouse.
2. Runs `CREATE OR REPLACE TABLE verint_survey_responses` with the full Verint survey schema (all data columns typed `VARCHAR(16777216)`, plus `_loaded_at TIMESTAMP_TZ` and `file_name VARCHAR`).
3. Runs `CREATE OR REPLACE STAGE verint_stage` pointing at the S3 prefix, injecting the S3 resource's AWS credentials.
4. Runs `COPY INTO ... FROM @verint_stage` with `MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE`, pulling `file_name` from `METADATA$FILENAME` and `_loaded_at` from `METADATA$FILE_LAST_MODIFIED`.

Because both the table and the stage are recreated each run, the pipeline is effectively a full reload from whatever files are currently in the S3 prefix.

> **The Snowflake table holds no independent history; it mirrors whatever is currently in S3.** Every run drops the table (`CREATE OR REPLACE TABLE`) and rebuilds it by reloading every file in `verint/responses/`. If a file is removed from the S3 prefix (manual cleanup, lifecycle policy, partner rotation), those rows vanish from Snowflake on the next run. The S3 bucket is the only durable copy of the data, so retention and backup concerns belong there, not on the table. The cheapest missing-data signal is a day where the Snowflake row count goes *down* compared to the previous run; in the verified sample the row count has been strictly non-decreasing.

---

## Snowflake Tables

All tables live in the `verint` schema.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `verint.verint_survey_responses` | Verint survey response rows (one row per response) | Full replace (`CREATE OR REPLACE` + `COPY INTO`) |

Schema details:

- All survey/question/metadata columns are typed `VARCHAR(16777216)`.
- Two ingest metadata columns are added on every row: `_loaded_at` (`TIMESTAMP_TZ`, from `METADATA$FILE_LAST_MODIFIED`) and `file_name` (`VARCHAR`, from `METADATA$FILENAME`).
- An external stage `verint_stage` is recreated on each run, pointing at the S3 prefix above with the S3 resource's AWS credentials inlined.

---

## Jobs and Schedules

| Job | Schedule | Cron | Notes |
|-----|----------|------|-------|
| `verint_ingest_job` | 06:00 daily (America/New_York) | `0 6 * * *` | Single-asset job selecting `verint_pipeline` |

---

## Module Structure

```
sharkninja/verint/
|-- __init__.py
|-- _constants.py        # Group name, target table, S3 bucket, S3 prefix
|-- definitions.py       # Wires the asset, daily job, and schedule
|-- verint.md
|-- assets/
|   |-- __init__.py
|   |-- verint_assets.py # verint_pipeline asset + table/stage/copy DDL helpers
```
