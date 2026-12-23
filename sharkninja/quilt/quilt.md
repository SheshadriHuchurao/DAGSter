# Quilt

Dagster pipeline that loads Quilt.AI delivery files from S3 into the `QUILT` schema in Snowflake.

---

## Overview

Quilt.AI writes JSON delivery files to the `sn-prod-quilt-data` bucket.

A sensor watches the bucket. When the JSON file list changes, the job appends each new file to its landing table.

The folder of a file selects its table. A `.json` file in any other folder fails the run. The job ignores other file types.

### Data Sources

| Folder | Source | S3 Prefix | File Pattern | Landing Table |
|--------|--------|-----------|--------------|---------------|
| `trends`, `discourse` | `s3://sn-prod-quilt-data` | `quilt/` | `quilt/<delivery-date>/trends\|discourse/*.json` | `QUILT.RUNS` |
| `answers` | `s3://sn-prod-quilt-data` | `quilt/` | `quilt/<delivery-date>/answers/*.json` | `QUILT.ANSWERS` |
| `components` | `s3://sn-prod-quilt-data` | `quilt/` | `quilt/<delivery-date>/components/*.json` | `QUILT.COMPONENTS` |
| `product-response-pools` | `s3://sn-prod-quilt-data` | `quilt/` | `quilt/<delivery-date>/product-response-pools/*.json` | `QUILT.PRODUCT_RESPONSE_POOLS` |

Terraform in `sharkninjadata/terraform` (`quilt-stack`) owns the bucket and the role that Quilt.AI uses to write to it.

Each table keeps the full JSON object in `raw_data`. Downstream staging deduplicates rows and reads each delivery layout.

### Source File Cadence

Quilt.AI puts each delivery in a new dated folder. A delivery has only new results.

The cadence is irregular and request-driven. Known deliveries under `s3://sn-prod-quilt-data/quilt/`:

- `quilt/2026-10-26/`: 8 `trends` files and 8 `discourse` files, uploaded 2026-10-28 07:50 UTC (16 rows in `DATA_LAKE.QUILT.RUNS`).
- `quilt/2026-12-11/`: 25 `product-response-pools` JSON files plus `manifest.csv` and `README.txt`, uploaded 2026-12-11 11:06 UTC.

Run this query against production to inspect loaded deliveries:

```sql
select
    split_part(source_filename, '/', 2) as delivery_folder,
    pipeline,
    count(*) as files,
    count(distinct run_id) as runs,
    min(_source_modified_at) as first_modified_utc,
    max(_loaded_at) as last_loaded_at
from data_lake.quilt.runs
group by all
order by delivery_folder desc, pipeline;
```

---

## Architecture

```mermaid
flowchart LR
    subgraph Load
        quilt_runs["quilt_runs (COPY, append)"]
        quilt_answers["quilt_answers (COPY, append)"]
        quilt_components["quilt_components (COPY, append)"]
        quilt_product_response_pools["quilt_product_response_pools (COPY, append)"]
    end
    quilt_runs --> SF_RUNS[("Snowflake QUILT.RUNS")]
    quilt_answers --> SF_ANSWERS[("Snowflake QUILT.ANSWERS")]
    quilt_components --> SF_COMPONENTS[("Snowflake QUILT.COMPONENTS")]
    quilt_product_response_pools --> SF_POOLS[("Snowflake QUILT.PRODUCT_RESPONSE_POOLS")]
```

```mermaid
flowchart LR
    s3["S3 sn-prod-quilt-data (quilt/)"] --> sensor["quilt_delivery_sensor: hash of key, ETag and upload time"]
    sensor -- "hash unchanged" --> skip["Skip"]
    sensor -- "hash changed" --> job["quilt_ingest run (run key = hash)"]
    job --> stage["Replace stage QUILT.DELIVERY_STAGE"]
    stage --> copy_runs["COPY trends|discourse/*.json, no FORCE, SKIP_FILE"]
    stage --> copy_answers["COPY answers/*.json, no FORCE, SKIP_FILE"]
    stage --> copy_components["COPY components/*.json, no FORCE, SKIP_FILE"]
    stage --> copy_pools["COPY product-response-pools/*.json, no FORCE, SKIP_FILE"]
    stage --> list_stage["LIST stage: fail on unrouted .json files"]
    copy_runs --> runs[("QUILT.RUNS")]
    copy_answers --> answers[("QUILT.ANSWERS")]
    copy_components --> components[("QUILT.COMPONENTS")]
    copy_pools --> pools[("QUILT.PRODUCT_RESPONSE_POOLS")]
```

- One multi-asset (`quilt_delivery`) sets up the schema, tables, and stage once. It then runs the four COPY statements in order.
- The COPY has no `FORCE`. Snowflake load metadata for the table skips the files that the table has already loaded.
- If Quilt.AI writes a file again, the file gets a new upload time. The sensor requests a run, and the COPY loads the file as a new row.
- `SKIP_FILE` lets the other files load when one file is bad. The asset then fails the run and names each skipped file.
- After the four COPY statements, the asset lists the stage. It fails the run if any `.json` file does not match a landing folder.
- A new run of the job loads only the files that did not load before.

---

## Snowflake Tables

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `QUILT.RUNS` | One row for each delivered run file | Append with `COPY INTO`; Snowflake load metadata skips loaded files |
| `QUILT.ANSWERS` | One row for each delivered answer file | Append with `COPY INTO`; Snowflake load metadata skips loaded files |
| `QUILT.COMPONENTS` | One row for each delivered component file | Append with `COPY INTO`; Snowflake load metadata skips loaded files |
| `QUILT.PRODUCT_RESPONSE_POOLS` | One row for each delivered product response pool file | Append with `COPY INTO`. Snowflake load metadata skips loaded files. |

### `QUILT.RUNS`

| Column | Type | Description |
|--------|------|-------------|
| `run_id` | `VARCHAR NOT NULL` | Quilt run identifier, from the file |
| `pipeline` | `VARCHAR` | Quilt pipeline that made the run, for example `trends` or `discourse` |
| `raw_data` | `VARIANT NOT NULL` | The full run file, unchanged |
| `source_filename` | `VARCHAR NOT NULL` | S3 key of the file. Its date folder is the delivery date |
| `_source_modified_at` | `TIMESTAMP_NTZ NOT NULL` | S3 last-modified time of the file, in UTC |
| `_loaded_at` | `TIMESTAMP_TZ NOT NULL` | Time that the job wrote the row |
| `_run_id` | `VARCHAR NOT NULL` | Dagster run that loaded the row |

### `QUILT.ANSWERS`

| Column | Type | Description |
|--------|------|-------------|
| `question_id` | `VARCHAR NOT NULL` | Quilt question identifier, from `qid` in the file |
| `raw_data` | `VARIANT NOT NULL` | The full answer file, unchanged |
| `source_filename` | `VARCHAR NOT NULL` | S3 key of the file. Its date folder is the delivery date |
| `_source_modified_at` | `TIMESTAMP_NTZ NOT NULL` | S3 last-modified time of the file, in UTC |
| `_loaded_at` | `TIMESTAMP_TZ NOT NULL` | Time that the job wrote the row |
| `_run_id` | `VARCHAR NOT NULL` | Dagster run that loaded this row |

### `QUILT.COMPONENTS`

| Column | Type | Description |
|--------|------|-------------|
| `component_id` | `VARCHAR NOT NULL` | Quilt component identifier, from `id` in the file |
| `component_type` | `VARCHAR` | Component kind from `type`: `run` or an evidence document kind |
| `run_id` | `VARCHAR` | Quilt run identifier of a run component. NULL for evidence documents |
| `raw_data` | `VARIANT NOT NULL` | The full component file, unchanged |
| `source_filename` | `VARCHAR NOT NULL` | S3 key of the file. Its date folder is the delivery date |
| `_source_modified_at` | `TIMESTAMP_NTZ NOT NULL` | S3 last-modified time of the file, in UTC |
| `_loaded_at` | `TIMESTAMP_TZ NOT NULL` | Time that the job wrote the row |
| `_run_id` | `VARCHAR NOT NULL` | Dagster run that loaded the row |

### `QUILT.PRODUCT_RESPONSE_POOLS`

| Column | Type | Description |
|--------|------|-------------|
| `product_slug` | `VARCHAR NOT NULL` | Quilt product slug, from `product.slug` in the file |
| `schema_version` | `VARCHAR` | Schema version of the response pool file, from `schema_version` |
| `document_status` | `VARCHAR` | Publication status of the response pool file, from `document_status` |
| `raw_data` | `VARIANT NOT NULL` | The full product response pool file, unchanged |
| `source_filename` | `VARCHAR NOT NULL` | S3 key of the file. Its date folder is the delivery date |
| `_source_modified_at` | `TIMESTAMP_NTZ NOT NULL` | S3 last-modified time of the file, in UTC |
| `_loaded_at` | `TIMESTAMP_TZ NOT NULL` | Time that the job wrote the row |
| `_run_id` | `VARCHAR NOT NULL` | Dagster run that loaded the row |

When Quilt.AI sends a file again, the table has two rows for that key. Use the row with the latest `_source_modified_at` (partitioned by `source_filename` for `QUILT.PRODUCT_RESPONSE_POOLS` so separate dated deliveries remain distinct):

```sql
select *
from data_lake.quilt.runs
qualify row_number() over (
    partition by run_id
    order by _source_modified_at desc, _loaded_at desc
) = 1;
```

---

## Jobs and Schedules

| Name | Type | Contents | Schedule (UTC) | Cron |
|------|------|----------|----------------|------|
| `quilt_delivery_sensor` | Sensor | Requests a `quilt_ingest` run when the file list changes. RUNNING by default in branch deployments and PROD | every 15 minutes | n/a |
| `quilt_ingest` | Job | `quilt_runs`, `quilt_answers`, `quilt_components`, `quilt_product_response_pools` | by the sensor | n/a |

- The sensor skips a tick while a `quilt_ingest` run is active. The next tick then sees the change.
- The sensor moves its cursor when it requests a run. To load again after a failed run, start the run again from the UI.

---

## Module Structure

```
sharkninja/quilt/
|-- __init__.py
|-- _constants.py       # Bucket, prefix, schema, table and stage names
|-- _snowflake.py       # Landing table specs, Snowflake client, COPY parsing
|-- definitions.py      # Asset, job and sensor wiring
|-- quilt.md
|-- assets/
|   |-- __init__.py
|   |-- deliveries.py   # quilt_delivery multi-asset
|-- sql/
|   |-- .sqlfluff
|   |-- copy_answers.sql
|   |-- copy_components.sql
|   |-- copy_product_response_pools.sql
|   |-- copy_runs.sql
|   |-- create_tables.sql
|   |-- list_delivery_stage.sql
```
