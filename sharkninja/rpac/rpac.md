# RPAC Warehouse Pallet Scanning Events

Dagster pipeline for ingesting RPAC/Anexya warehouse RFID pallet scanning-event
CSV files into Snowflake — **one typed table per operation-type folder**.

---

## Business context

SharkNinja warehouses print a **shipment sticker** that goes onto every pallet.
When the pallet passes through the **RPAC scanner**, every **SKU and serial
number** within the pallet is recognised. That information is then timestamped
alongside the **shipment number, warehouse and location**, and passed into an
S3 bucket.

This lets us **connect a serial number with a shipment event in a warehouse**:
so if we place test orders with a reseller, we can trace the product's serial
back to the shipment — and therefore track down **who it was originally sent
to** (surfacing diverted / grey-market stock back to the original shipment).

Two vendors are involved:

- **RPAC** — owns the RFID scanning **hardware** installed in the warehouses.
- **Anexya** — the organisation that **maintains the data pipeline carrying the
  scan data from RPAC's hardware through to SharkNinja**, including the CSV feed
  (into their own S3 bucket) that this Dagster pipeline ingests.

---

## Overview

Anexya writes CSV exports of the scan events to **its own S3 bucket**, into one
**folder per operation type**. This pipeline loads each folder into its own
Snowflake table:

| Anexya folder | `Operation.Type` in the data | Snowflake table |
|---|---|---|
| `/shipping/` | `Shipping` | `RPAC.SHIPPING` |
| `/order_packing/` | `Order Packing` | `RPAC.ORDER_PACKING` |
| `/shipping_hh/` | `Ship by Load` | `RPAC.SHIPPING_HH` |
| `/checkload/` | `Open Load` | `RPAC.CHECKLOAD` |

(All four folders currently share one identical 42-column schema; the folder
name is not the same string as `Operation.Type`.)

Per folder, one asset (`rpac_<folder>`) does three things:

1. **List** the `.csv` files in the folder (Anexya-owned bucket).
2. **Copy** them into our S3 bucket (`DAGSTER_AWS_BUCKET`) under
   `rpac/<folder>/`, rewriting **only the CSV header** so column names are clean
   identifiers (`.` and other non-identifier chars → `_`, upper-cased, e.g.
   `Operation.Location` → `OPERATION_LOCATION`, `PO#` → `PO`). Data rows are
   copied byte-for-byte.
3. **Load** into the table: ensure it exists, reconcile columns, then
   `COPY INTO` matching columns **by name**.

New-file detection is delegated to Snowflake: `COPY INTO ... FORCE = FALSE`
skips files already in the table's load history. The header rewrite is
deterministic, so re-uploading an already-loaded file keeps the S3 ETag stable
and Snowflake still skips it.

### Data flow

| Step | From | To | Auth |
|------|------|----|------|
| 1. List | Anexya bucket `ANEXYA_S3_BUCKET` @ `/<folder>/` (`.csv`) | — | Dedicated Anexya creds (`ANEXYA_S3_*`) |
| 2. Copy (+header normalize) | pulled `.csv` | our `DAGSTER_AWS_BUCKET` @ `rpac/<folder>/` | `new_s3_resource` (`DAGSTER_AWS_*`) |
| 3. Load | external stage over `DAGSTER_AWS_BUCKET`/`rpac/<folder>/` | `RPAC.<TABLE>` (in the session database) | `snowflake` resource (mirrors haus) |

---

## Schema resilience

The asset reads each file's header, groups files by their (normalized) header,
and builds a **positional** `COPY INTO t (col1, …, colN, _FILENAME, _LOADED_AT)
FROM (SELECT $1, …, $N, METADATA$FILENAME, <load-ts> FROM @stage)` where the
target column list is derived from that group's own header. It reconciles the
table before loading:

- **A column is missing from a file** → it is simply absent from that group's
  target list, so it loads as **`NULL`** for those rows (order is irrelevant —
  each file is mapped by its own header).
- **A file introduces a new column** → the asset runs `ALTER TABLE … ADD COLUMN`
  first, appending it **to the right**, then includes it in the mapping.
- Columns are never dropped from the table — history is preserved.

This means the vendor feed can drift without a code change, even though today
all files share one schema. (We use explicit positional mapping rather than
`MATCH_BY_COLUMN_NAME`, which did not engage reliably on this account.)

---

## Snowflake tables

Each `RPAC.<TABLE>` (via the `snowflake` resource, in the **session database** —
the database is not hardcoded, exactly like haus), load mode **append**.

| Column | Type | Meaning |
|--------|------|---------|
| `_LOADED_AT` | `TIMESTAMP_TZ` | Load time (`METADATA$START_SCAN_TIME`; column also defaults to `CURRENT_TIMESTAMP()`) |
| `_FILENAME` | `VARCHAR` | Source staged file (`METADATA$FILENAME`) |
| *(source columns)* | `VARCHAR` | One per CSV column, normalized name, in file order; new ones appended right |

All source columns are `VARCHAR` to preserve raw vendor values verbatim; empty
fields load as `NULL`. Typing/parsing is deferred to downstream models.

---

## Configuration

Credentials and buckets are not hard-coded — they come from environment
variables:

- **Anexya source bucket** → `ANEXYA_S3_BUCKET`, `ANEXYA_S3_KEY_ID`,
  `ANEXYA_S3_SECRET_KEY` (read in `assets/scan_events.py::_source_s3_client`).
- **Our landing bucket** → `new_s3_resource` + stage credentials:
  `DAGSTER_AWS_BUCKET`, `DAGSTER_AWS_ACCESS_KEY_ID`,
  `DAGSTER_AWS_SECRET_ACCESS_KEY`.
- **Snowflake** → the shared `snowflake` resource; database from
  `SNOWFLAKE_DATABASE`. Objects qualified by schema only (`RPAC.<name>`).

The folder → table mapping lives in `_constants.py` (`FOLDERS`).
`SCHEDULE_CRON` (`0 8 * * *`) is a placeholder — confirm the drop cadence.

> **Note:** the external stage is created with AWS access keys (via
> `BaseClient.create_stage_from_env_vars`, the same helper haus uses). If a
> Snowflake **storage integration** is preferred (no keys in SQL), swap
> `Client.ensure_stage` accordingly.

---

## Assets, jobs and schedules

| Asset | Table | Purpose |
|-------|-------|---------|
| `rpac_shipping` | `RPAC.SHIPPING` | list → copy → reconcile → COPY |
| `rpac_order_packing` | `RPAC.ORDER_PACKING` | list → copy → reconcile → COPY |
| `rpac_shipping_hh` | `RPAC.SHIPPING_HH` | list → copy → reconcile → COPY |
| `rpac_checkload` | `RPAC.CHECKLOAD` | list → copy → reconcile → COPY |

| Job | Schedule | Cron |
|-----|----------|------|
| `rpac_scan_events_job` (all four assets) | `SCHEDULE_CRON` @ `America/New_York` | `0 8 * * *` *(placeholder — confirm)* |

---

## Module structure

```
sharkninja/rpac/
|-- __init__.py
|-- _constants.py                     # folder->table config, creds, schema/schedule
|-- _snowflake.py                     # Snowflake client (create/reconcile table, stage, copy)
|-- definitions.py                    # assets, job, schedule
|-- list_source_files.py              # ad-hoc: list what's in the Anexya bucket (discovery)
|-- rpac.md
|-- assets/
|   |-- __init__.py
|   |-- scan_events.py                # per-folder asset factory (folder_assets)
`-- sql/                              # (empty — COPY is built in _snowflake.py)
```
