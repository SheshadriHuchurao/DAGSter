# Kyra

Dagster pipelines for Kyra. One exports TikTok Shop video performance to Kyra's S3 bucket. One loads Kyra's social media post exports into Snowflake.

---

## Overview

The module moves data in both directions.

- **Export:** an hourly job writes a Snowflake table to the Kyra S3 bucket.
- **Ingestion (GDPM-11184):** one job per feed loads Kyra's social media post exports from S3 into Snowflake.

### Data Sources

| Pipeline | Source | Source Object | Destination |
|----------|--------|---------------|-------------|
| TikTok Shop Video Performance | Snowflake | `PROD.DATA_STORE.TIKTOK_SHOP_VIDEO_PERFORMANCE` | `s3://sn-prod-kyra-data/{env}/tiktok_shop_video_performance/{YYYY-MM-DD}.csv.gz` |
| Social Media Posts (prod) | Kyra, S3 | `s3://sn-prod-kyra-data/kyra-exports/sharkninja_full_export_*` | `DATA_LAKE.KYRA.SOCIAL_MEDIA_POSTS` |
| Social Media Posts (staging) | Kyra, S3 | `s3://sn-test-kyra-data/kyra-exports/sharkninja_full_export_*` | `DATA_LAKE.KYRA_TEST.SOCIAL_MEDIA_POSTS_TEST` |

- For the export, `{env}` comes from `sharkninja.common.env_id.path` (for example `prod`, `stg`, or a developer path).
- For the export, `{YYYY-MM-DD}` is the date the run started in America/New_York.
- The prod bucket also holds our own exports under `prod/` (TikTok ads, TikTok Shop video performance, order status).
- The ingestion reads only `kyra-exports/sharkninja_full_export_*`.

### Social Media Posts Export Files

- Each file is a full snapshot of every post Kyra tracks: about 990k rows, 1.6 GB, plain CSV, about 103 columns.
- Hourly names are `sharkninja_full_export_YYYY-MM-DD-HHMM.csv`. The time is UTC.
- Daily names are `sharkninja_full_export_YYYY-MM-DD.csv`. They exist from 2026-05-12 to 2026-06-30.
- Prod holds 2,005 hourly files and 41 daily files (measured 2026-11-02).
- The run does not load any other name under the prefix. It logs a warning for such a file if it is less than 7 days old.

### Source File Cadence

Measured on 2026-11-02 from the S3 file listing.

- Daily files: 2026-05-12 to 2026-06-30.
- About 4 files a day: 2026-06-30 to 2026-08-18.
- Hourly files since 2026-08-19. October has 23 to 24 files a day.
- Last 30 days: the longest gap between files is 2 hours.
- A file lands a median 27 minutes after the time in its name. The 95th percentile is 135 minutes. The maximum is 252 minutes.
- Staging feed: ad hoc, 15 files in total. One file came on 2026-10-23, then 14 files (named 00:30 to 13:30) together on 2026-10-28.

To re-check the cadence, count the files loaded per day in the last 30 days. The times are UTC.

```sql
SELECT
    LEFT(SPLIT_PART(_file_name, 'sharkninja_full_export_', 2), 10) AS export_day,
    COUNT(DISTINCT _file_name) AS files_loaded,
    MIN(_file_last_modified) AS first_landed,
    MAX(_file_last_modified) AS last_landed
FROM data_lake.kyra.social_media_posts
WHERE _file_last_modified >= DATEADD(DAY, -30, SYSDATE())
GROUP BY export_day
ORDER BY export_day DESC
LIMIT 30;
```

---

## Architecture

### Asset graph

The module has three assets. They have no dependencies on each other.

```mermaid
flowchart LR
    subgraph Export["Export job"]
        TSV["tiktok_shop_video_performance<br/>Snowflake to S3"]
    end
    subgraph IngestProd["Prod ingest job (hourly)"]
        SMP["social_media_posts<br/>COPY, prod feed"]
    end
    subgraph IngestStaging["Staging ingest job (every 4 hours)"]
        SMPT["social_media_posts_test<br/>COPY, staging feed"]
    end
    TSV --> S3OUT[("S3: sn-prod-kyra-data<br/>prod/tiktok_shop_video_performance")]
    S3P[("S3: sn-prod-kyra-data<br/>kyra-exports/")] --> SMP --> SF1[("Snowflake<br/>KYRA.SOCIAL_MEDIA_POSTS")]
    S3T[("S3: sn-test-kyra-data<br/>kyra-exports/")] --> SMPT --> SF2[("Snowflake<br/>KYRA_TEST.SOCIAL_MEDIA_POSTS_TEST")]
```

The two ingest assets share one function. They differ in bucket, schema, table and cadence. The staging asset has no asset checks.

### Social media posts data flow

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant S3 as S3 kyra-exports
    participant SF as Snowflake

    DG->>SF: create schema and table if missing; replace file format and stage
    DG->>SF: read the files already in the table, with row counts
    DG->>S3: list files, keep names that match the pattern
    DG->>S3: read the header of each new file (ranged read)
    DG->>SF: add new columns as VARCHAR
    DG->>SF: COPY a batch of files (SKIP_FILE on error)
    DG->>SF: read the COPY result, one row per file
    DG->>SF: run asset checks (prod feed only)
```

### How the ingestion works

1. The run lists the export files and removes the ones already in the table, by `_file_name`.
2. It loads the rest oldest first, in batches of 100 files per COPY. Each COPY commits on its own.
3. Outside prod, a run loads only the newest 3 files not yet loaded. The rest wait for later runs.
4. Before each COPY, the run reads every file header. It adds each new column to the table as VARCHAR.
   - The test table also gets each prod table column that it lacks, as an empty column. dbt reads both tables the same way.
5. The run does not copy a file with no readable header. That file fails alone, and the other files still load.
6. A column that Kyra stops sending stays in the table. Its value is NULL for the new rows. The job drops no column.
7. Snowflake skips a rejected file whole, so the table never holds half a snapshot. A file in the table loaded in full.
8. The good files commit. Then the run fails and names the rejected files. The next run tries them again.
9. If Kyra replaces a loaded file in S3, the run logs a warning. It does not reload the file, because the table is append only.
10. The first prod load is about 2,050 files in one run of about 6 hours. A run that stops keeps the batches it committed.
11. Each run groups the whole table by `_file_name` once. On a 2.9 billion row table, that took about 100 seconds on XS.

### Asset checks (prod feed only)

| Check | Severity | Rule |
|-------|----------|------|
| `is_fresh` | Error (blocking) | Takes the newest export by the time in its name. Fails when its S3 upload was over 5 hours before the listing. |
| `row_count_is_steady` | Warn | Warns when the newest loaded snapshot, by export time, has under 90% of the rows of the one before it. |

- The 5 hour limit sits above normal upload gaps, which reach 4 hours (30 days to 2026-11-02).
- A low row count usually means Kyra wrote a truncated export.

---

## Snowflake Tables

Database: `DATA_LAKE` (prod). The job creates each schema and table if it is missing.

| Table | Feed | Purpose |
|-------|------|---------|
| `KYRA.SOCIAL_MEDIA_POSTS` | Prod | One row per post per export file. Append only. |
| `KYRA_TEST.SOCIAL_MEDIA_POSTS_TEST` | Staging | Same shape as the prod table. |

The staging names come from the ticket, which asks for these exact names.

### Data table columns

| Column | Type | Meaning |
|--------|------|---------|
| Kyra columns | VARCHAR | Every Kyra column, upper case. The list changes often (see below). |
| `_file_name` | VARCHAR | The S3 key, as `kyra-exports/<file>`. |
| `_file_last_modified` | TIMESTAMP_NTZ | When the file landed in S3, in UTC. |
| `_loaded_at` | TIMESTAMP_TZ | When Snowflake started the COPY. One COPY loads many files, so many files share a value. |

### Reading the data

- Each row is one post in one export file. The same post appears in every file that holds it.
- `post_id` is not unique inside a file (about 31 duplicates per file). The job loads them as they are.
- To read the latest snapshot, pick the newest file by its name. Do not use `_loaded_at`.
- Columns change often: 12 header changes between May and October 2026, and 112 distinct columns over time.
- On 2026-09-08, Kyra renamed 7 columns. A new name is a new column. The old column is NULL for newer rows.

---

## Jobs and Schedules

| Job | Assets | Schedule | Cron | Timezone |
|-----|--------|----------|------|----------|
| `kyra_tiktok_shop_video_performance` | `tiktok_shop_video_performance` | `kyra_schedule` (hourly at :00) | `0 * * * *` | America/New_York |
| `kyra_social_media_posts_ingest` | `social_media_posts` | `kyra_social_media_posts_schedule` (hourly at :00) | `0 * * * *` | America/New_York |
| `kyra_social_media_posts_test_ingest` | `social_media_posts_test` | `kyra_social_media_posts_test_schedule` (every 4 hours) | `0 */4 * * *` | America/New_York |

- All three schedules use `env_id.default_schedule_status`: RUNNING in STG and PROD, STOPPED in DEV.
- Each schedule skips a tick while a run of its job is in progress.
- The export object key holds only the date. Skipping overlapping runs means the newest completed run always holds the day's data.
- Each ingest schedule skips a tick while its feed's load runs, such as the first prod load.
- Each prod run loads the newest hourly file, or more after a gap. Kyra uploads each file by :58 past the hour.
- A transient failure (network, Snowflake) retries up to 2 times. The delay starts at 60 seconds and grows with each retry.
- The run does not retry a file that Snowflake rejects. The next scheduled run tries it again.
- Each feed has its own Dagster pool. A pool limit of 1 on the deployment stops two loads of one feed running at once.
- A file that Snowflake skips as loaded before, with no rows in the table, fails the run. A person must reconcile it.
- A Kyra file with no data rows loads 0 rows. The next run then fails on it in this way.

---

## Module Structure

```
sharkninja/kyra/
|-- __init__.py
|-- _constants.py        # Buckets, schedules, feeds, file name pattern, batch size, check limits
|-- _exports.py          # Lists export files, picks files to load, reads headers
|-- _snowflake.py        # Snowflake client for the Kyra schema
|-- definitions.py       # Loads the assets, defines the three jobs and their schedules
|-- kyra.md              # This file
|-- assets/
|   |-- __init__.py
|   |-- social_media_posts.py             # S3 -> Snowflake ingestion, one asset per feed
|   |-- tiktok_shop_video_performance.py  # Snowflake -> S3 export
|-- sql/
|   |-- add_column.sql                    # Adds a VARCHAR column
|   |-- create_file_format.sql
|   |-- create_table.sql
|   |-- load_files.sql                    # COPY of one batch of files
|   |-- select_copy_results.sql           # Each file's result from that COPY
|   |-- select_loaded_files.sql           # Files in the table, with row counts
|   |-- select_table_columns.sql
|   |-- tiktok_shop_video_performance.sql # Export query
```

Unit tests are in `tests/unit/kyra/`.

---

## TikTok Shop Video Performance Export

The export runs one query on `PROD.DATA_STORE.TIKTOK_SHOP_VIDEO_PERFORMANCE`. It streams the result to a temporary gzipped CSV.

Then it uploads the file to the Kyra S3 bucket.

Each run writes one object, named by the run's date in `America/New_York`. The bucket holds one object per day. The hourly runs refresh it.

```mermaid
flowchart LR
    SFQ[("Snowflake<br/>TIKTOK_SHOP_VIDEO_PERFORMANCE")] --> STREAM["stream_query_to_file<br/>chunked pandas read, gzip CSV"]
    STREAM --> TMP["local temp file<br/>csv.gz"]
    TMP --> UP["S3 upload<br/>Content-Type: application/gzip"]
    UP --> OBJ[("s3://sn-prod-kyra-data/env/<br/>tiktok_shop_video_performance/date.csv.gz")]
```

Implementation notes:

1. The query is in `sql/tiktok_shop_video_performance.sql`, so the SQL stays out of the Python source.
2. `stream_query_to_file` appends `DEFAULT_CHUNK_SIZE` rows at a time to the gzip file. Memory never holds the full result.
3. The run reads the date at start, in America/New_York. A run that starts at 11:00 PM ET keeps that date, even if the upload ends after midnight.
4. Each object is a full snapshot, not a delta. A second run on the same date overwrites the object.
5. The asset gets the S3 client from `new_s3_resource`. A `hasattr(..., "get_client")` fallback handles both the wrapped and the unwrapped client.

S3 layout:

```
s3://sn-prod-kyra-data/
|-- prod/tiktok_shop_video_performance/
|   |-- 2026-05-20.csv.gz
|   |-- 2026-05-21.csv.gz
|-- stg/tiktok_shop_video_performance/
|-- <dev-user>/tiktok_shop_video_performance/
|-- kyra-exports/                  # written by Kyra, read by the ingestion
```

---

## Resources Used

| Resource Key | Type | Purpose |
|--------------|------|---------|
| `snowflake` | `SnowflakeResource` (shared) | Runs the export query. Runs the ingestion SQL. |
| `new_s3_resource` | `S3Resource` (shared) | Uploads the export. Lists and reads the Kyra export files. Builds the Snowflake stage. |

Both are defined in `sharkninja/common/definitions.py`. The module does not redefine them.

---

## Reference

- Export source table: `PROD.DATA_STORE.TIKTOK_SHOP_VIDEO_PERFORMANCE`
- Buckets: `sn-prod-kyra-data` (prod), `sn-test-kyra-data` (staging)
- Streaming helper: [`sharkninja/components/_export_utils.py`](../components/_export_utils.py)
- Shared resources: [`sharkninja/common/definitions.py`](../common/definitions.py)
