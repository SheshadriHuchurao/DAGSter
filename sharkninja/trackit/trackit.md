# TrackIT

Dagster pipeline for ingesting the TrackIT (IQAX) active-shipments feed into the `TRACKIT` schema in Snowflake, with a gzipped, date-partitioned raw archive in S3.

---

## Overview

This module pulls the full set of currently active shipments from the TrackIT Power BI API in a single request, archives the raw payload to S3 as a gzipped, date-partitioned file, and loads it into Snowflake as a daily full-snapshot overwrite. Every source field is mapped to a typed column, and the complete original record is retained in a `_RAW` VARIANT column so no field is ever dropped, even if the API adds new ones.

### Data Sources

| Pipeline | Source | Endpoint | Description |
|----------|--------|----------|-------------|
| Active Shipments | TrackIT API (IQAX) | `GET https://api.iqax.com/trackit-power-bi/allActiveShipments` | All currently active global shipments (one JSON array) |

The endpoint returns a complete snapshot of every active shipment on each call (no pagination, no delta parameter). Authentication is a subscription key sent in the `Ocp-Apim-Subscription-Key` header, read at runtime from the `TRACKIT_API_KEY` environment variable.

---

## Architecture

```mermaid
flowchart LR
    subgraph Extract_Land
        A["trackit_shipments_to_s3 (GET -> gzip -> S3 dt=YYYY-MM-DD)"]
    end
    subgraph Stage
        B["trackit_shipments_snowflake_stage (CREATE table + staging + stage)"]
    end
    subgraph Load
        C["trackit_load_shipments_to_snowflake (staging COPY + UPDATE -> atomic INSERT OVERWRITE)"]
    end
    A --> B --> C
```

```mermaid
flowchart LR
    api["TrackIT API"] -->|"gzipped raw JSON"| s3["S3: trackit/all_active_shipments/dt=YYYY-MM-DD/all_active_shipments_ts.json.gz"]
    s3 -->|"external stage + FILES=(today)"| stg["TRACKIT.TRACKIT_SHIPMENTS_STAGING"]
    stg -->|"INSERT OVERWRITE (atomic swap)"| tbl["TRACKIT.TRACKIT_SHIPMENTS"]
```

Each daily run:

1. **`trackit_shipments_to_s3`** downloads the entire `allActiveShipments` payload, validates it is a JSON array of objects, counts the records, gzips the raw bytes, and uploads to a timestamp-versioned key `trackit/all_active_shipments/dt=YYYY-MM-DD/all_active_shipments_<ts>.json.gz`. Download and upload happen in one step (no cross-step local file). Transient failures (connection errors, `429`/`5xx`) are retried with linear backoff. If the API returns zero shipments the run fails fast, so the downstream overwrite never wipes the table with an empty result.
2. **`trackit_shipments_snowflake_stage`** ensures the schema, the typed table, a transient staging table, and the external stage exist (idempotent `CREATE ... IF NOT EXISTS`).
3. **`trackit_load_shipments_to_snowflake`** performs an **atomic, validated full-snapshot refresh**: `TRUNCATE` the staging table, `COPY` this run's pinned file (`FILES=(...)`, `FORCE=TRUE`, `ON_ERROR=ABORT_STATEMENT`) into the staging `_RAW` VARIANT column, a name-bound `UPDATE` derives every typed column from `_RAW`, then **the staged row count is asserted against the source record count**. Only if it matches does a single `INSERT OVERWRITE` swap the staged rows into the live table. So a bad or mis-counted load fails **before** the swap and leaves the previous good snapshot intact; the live table is never left empty or partially written.

### S3 raw archive (history)

Every run is kept immutably as its own timestamp-versioned file under a per-day partition, e.g. `dt=2026-07-15/all_active_shipments_<ts>.json.gz` (where `<ts>` is a microsecond-precision timestamp), gzipped (~13x smaller than raw JSON, byte-for-byte fidelity after decompress). Intra-day reruns each write a new file (they are retained, not overwritten), so history is explicit in the key and does not depend on S3 bucket versioning; older days and older runs are untouched. The upload asset passes the exact key it just wrote to the loader, which reads precisely that one file via `FILES=('dt=YYYY-MM-DD/all_active_shipments_<ts>.json.gz')` - never all files, never a "latest" guess.

### Why the load is built this way

- **`_RAW` VARIANT** is an insurance policy: the single-column `COPY` that fills it cannot fail on a bad value, and it preserves the complete original record, so unmapped/future fields stay queryable and nothing is lost.
- **`TRY_TO_*` casts** turn a malformed value into `NULL` in its typed column instead of aborting the load. Timestamp casts fall back across `YYYYMMDDHH24MISS.FF3` / `YYYYMMDDHH24MISS` / `YYYYMMDD`, and numeric measures use scale-3 decimals so fractional values are not silently rounded.
- **Name-bound mapping** (`col = _RAW:"<jsonKey>"::<type>`) is independent of column/statement order, so a SQL formatter reordering targets cannot misalign data.
- **Atomic staging swap** keeps the live table consistent even on partial failure.

---

## Snowflake Tables

All objects live in the `TRACKIT` schema.

| Object | Purpose | Load Mode |
|--------|---------|-----------|
| `TRACKIT.TRACKIT_SHIPMENTS` | One row per active shipment, full daily snapshot | Full replace (atomic `INSERT OVERWRITE` from staging) |
| `TRACKIT.TRACKIT_SHIPMENTS_STAGING` | Transient load/typing scratch table | Truncated + rebuilt each run |
| `TRACKIT.TRACKIT_SHIPMENTS_STAGE` | External stage over the S3 archive prefix | n/a |

Schema details:

- 107 typed columns mapped from the API fields. Date/time fields (encoded by the source as `YYYYMMDDHHMMSS.FFF` strings) are `TIMESTAMP_NTZ`; genuine measures are `NUMBER(38,3)` (variances, elapsed times, issue age) or `FLOAT` (`GROSS_WEIGHT`); all other fields (including numeric-looking identifiers such as BL and IMO numbers) are `VARCHAR` to preserve exact source values.
- `_RAW VARIANT` holds the complete original JSON record, so any field not (yet) mapped to a typed column is still queryable and nothing is lost.
- `_LOADED_AT TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()` records ingest time.

---

## Jobs and Schedules

| Job | Schedule | Cron | Notes |
|-----|----------|------|-------|
| `trackit_active_shipments` | Daily at 04:00 America/New_York | `0 4 * * *` | Full snapshot overwrite; skips a tick if a prior run is still in progress |

The schedule's `default_status` defers to `env_id.default_schedule_status` (STOPPED in DEV, RUNNING in STG/PROD).

---

## Module Structure

```
sharkninja/trackit/
|-- __init__.py
|-- _constants.py            # domain, schema, table/stage/URL, schedule, S3 key builders
|-- _api.py                  # allActiveShipments client (single request + retries), returns raw bytes + count
|-- _snowflake.py            # BaseClient subclass: create_tables, load_staging, swap_into_table, count_staging_rows, count_rows
|-- definitions.py           # assets, job, daily schedule (skip-if-running)
|-- assets/
|   |-- __init__.py
|   |-- shipments.py         # to_s3 -> snowflake_stage -> load assets
|-- sql/
|   |-- .sqlfluff            # templater context for sqlfluff
|   |-- create_table.sql     # typed table + transient staging DDL (+ _RAW, _LOADED_AT)
|   |-- load_staging.sql     # TRUNCATE staging + COPY (FILES/FORCE) + name-bound UPDATE (live table untouched)
|   |-- swap_into_table.sql  # atomic INSERT OVERWRITE of validated staging into the live table
|   |-- count_rows.sql       # row count (live or staging table)
`-- trackit.md
```

---

## API Details

- **Authentication:** subscription key in the `Ocp-Apim-Subscription-Key` request header, sourced from `TRACKIT_API_KEY`.
- **Pagination:** none. `allActiveShipments` returns the full active set as a single JSON array on every call.
- **Delta / incremental:** the endpoint exposes no watermark or `modifiedSince` parameter, so extraction is always a full snapshot. History is retained instead via the dated S3 archive; the Snowflake table itself is a current-state mirror.
- **Rate limiting / transient errors:** requests are retried up to 4 attempts with linear backoff on connection errors and retryable status codes (`429`, `500`, `502`, `503`, `504`); other error statuses raise immediately.

### Future option: snapshot-history table

For point-in-time / trend analysis, an append-only `TRACKIT.TRACKIT_SHIPMENTS_HISTORY` table partitioned by a `SNAPSHOT_DATE` column could be added (each run appends the day's rows while the current table keeps overwriting). Not built yet - the dated S3 archive already preserves full raw history.
