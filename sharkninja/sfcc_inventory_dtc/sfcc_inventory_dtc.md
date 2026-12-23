# SFCC Inventory DTC

A Dagster pipeline that loads Salesforce Commerce Cloud (SFCC) inventory
exports from S3 into the `SFCC_INVENTORY_DTC` schema in Snowflake.

---

## Overview

SFCC writes one inventory snapshot CSV per country per sales channel to one S3
prefix.

Each run reads every file. It replaces each matching Snowflake table. After an
asset loads successfully, its table matches the latest file.

The module does not upload files. S3 is the source, not a staging area.

Both channels use the same CSV format. Both channels use the same loader:

| Channel | File pattern | Snowflake table | Countries |
|---------|--------------|-----------------|-----------|
| Storefront (DTC) | `export-inventory_{CC}-SharkNinja.csv` | `{CC}_INVENTORY` | CA, MX, US (3) |
| TikTok Shop marketplace | `export-inventory-marketplace_{CC}-SharkNinja.csv` | `TIKTOK_{CC}_INVENTORY` | MX, US (2) |

### Data Sources

| Source | Location | Description |
|--------|----------|-------------|
| SFCC inventory export | S3 prefix `data/sfcc_inventory/prod/` | One full-snapshot CSV per country per channel |

### Source File Cadence

**No stored history shows when SFCC writes the files.** These facts are from
checks on 2026-10-30 and 2026-11-03:

- SFCC overwrites each file at the same object key. Only the contents and
  `LastModified` change.
- The bucket never had S3 versioning. S3 has only the latest copy of each file.
- The Snowflake tables keep no history either. Each run replaces the table.
- The prefix had 5 files. On 2026-10-30, the checks found two drops: 12:31 to
  12:33 UTC and 13:35 to 13:38 UTC.
- On 2026-11-03, the check found one drop from 17:50 to 17:52 UTC.
- Each drop rewrote all 5 files in about two minutes.
- In each file, all rows have the same `CURRENT_DATE_TIME` value.
- That value is the export time in US Eastern time, for example
  `2026-11-03T12:50:59-0500`.
- The UTC offset changes with daylight saving time. It was `-0400` on
  2026-10-30 and `-0500` on 2026-11-03.
- The export time is 13 to 43 seconds before the `LastModified` time of the
  file.

SFCC controls the drop time. The exact frequency is unknown, so the job runs
**hourly**.

An unchanged file is safe to load again. The load replaces the table without
changing the business columns. Only `_LOADED_AT` changes.

After a run, compare the export time in the data with the load time to check
freshness. `_LOADED_AT` is in UTC:

```sql
select max(current_date_time) as exported_at, max(_loaded_at) as loaded_at
from data_lake.sfcc_inventory_dtc.tiktok_us_inventory;
```

### CSV Format

On 2026-10-30, a header comparison showed that all 5 files have the same 14
columns.

The loader changes each header to upper case. It replaces `-` with `_`. The
results are the Snowflake column names:

```
ID, PRICE, BOOK_PRICE, PROMO_PRICE, LEAST_PROMO_PRICE, INVENTORY, IN_STOCK,
PREORDER_BACKORDER_ALLOCATION, AVAILABILITY_STATUS, INSTOCK_DATE, PRODUCTTYPE,
ONLINE, INVENTORY_SPECIFICATIONS, CURRENT_DATE_TIME
```

The loader does not use a fixed schema. It reads all columns in the CSV. Then
`write_pandas` creates a table with the same columns.

If SFCC adds or removes a column, the next load includes that change. No code
change is necessary.

---

## Architecture

No asset depends on another asset. The asset graph has 5 nodes. It has no edges.

Each asset in `assets.py` does the full S3 -> Snowflake load for one file.

`_build_spec()` makes the load spec from the file name and the table name in
`_constants.py`.

```mermaid
flowchart LR
  subgraph storefront["Storefront channel"]
    ca["sfcc_inventory_ca"]
    mx["sfcc_inventory_mx"]
    us["sfcc_inventory_us"]
  end
  subgraph marketplace["TikTok Shop marketplace channel"]
    tiktok_mx["sfcc_inventory_tiktok_mx"]
    tiktok_us["sfcc_inventory_tiktok_us"]
  end
```

The data flow in one asset run:

```mermaid
sequenceDiagram
    participant SFCC as SFCC export
    participant S3 as S3 drop prefix
    participant DG as Dagster asset
    participant SF as Snowflake SFCC_INVENTORY_DTC

    SFCC->>S3: overwrite the country CSV at the same key
    DG->>S3: get_object
    S3-->>DG: CSV bytes
    Note over DG: read_csv as strings, upper-case headers, replace - with _, add _LOADED_AT
    DG->>SF: CREATE SCHEMA IF NOT EXISTS
    DG->>SF: write_pandas with overwrite, a full replace with no unique key
    Note over SF: storefront assets write CC_INVENTORY. TikTok assets write TIKTOK_CC_INVENTORY
    DG->>SF: ALTER TABLE to set _LOADED_AT NOT NULL
```

### Load semantics

On each run, `write_pandas(..., auto_create_table=True, overwrite=True)` drops
the table. Then it creates the table again. The results are:

- **Replace, not append.** Each successful run replaces the table. It does not
  add rows to the old data.
- **Same business data.** If the file does not change, a new run loads the same
  business columns. Only `_LOADED_AT` gets a new value.
- **No deduplication.** The loader does not remove duplicate rows. A duplicate
  row in the CSV is also a duplicate row in the table.
- **No history.** The table holds only the latest snapshot. If SFCC removes a
  row, the next load removes it too.
- **Text columns.** The loader reads every CSV column as a string. So every
  column is `TEXT`, except `_LOADED_AT`.
- **`_LOADED_AT` becomes NOT NULL.** `write_pandas` creates it as a nullable
  `TIMESTAMP_NTZ` column. An `ALTER TABLE` then sets it to NOT NULL.

If an S3 file is missing, its asset fails with `FileNotFoundError`. If the table
exists, it keeps the data from the last successful load.

A missing file does not stop the other 4 assets.

---

## Snowflake Tables

All tables are in the `SFCC_INVENTORY_DTC` schema. The loader creates the
schema if it does not exist.

Each table has a NOT NULL `_LOADED_AT` audit column. It holds the UTC load
time as `TIMESTAMP_NTZ`. Each load is a full replace.

| Country | Storefront table | TikTok Shop marketplace table |
|---------|------------------|-------------------------------|
| CA | `CA_INVENTORY` | None |
| MX | `MX_INVENTORY` | `TIKTOK_MX_INVENTORY` |
| US | `US_INVENTORY` | `TIKTOK_US_INVENTORY` |

The TikTok marketplace files have the same columns as the storefront files.
SFCC produces them for a different sales channel.

Separate tables identify the sales channel for downstream users.

`sql/alter_table_add_loaded_at.sql` is a one-time migration for the 3
storefront tables. The pipeline does not run it.

---

## Jobs and Schedules

| Job | Assets | Schedule (UTC) | Cron |
|-----|--------|----------------|------|
| `sfcc_inventory_dtc` | All 5 | Hourly, on the hour | `0 * * * *` |

The schedule is `sfcc_inventory_dtc_hourly`. It uses
`default_status=env_id.default_schedule_status`.

The schedule is `STOPPED` in DEV. It is `RUNNING` in STG/PROD.

To add a file, add its file name and table name to `_constants.py`. Then add
an asset to `assets.py` that calls `_build_spec()` with them.

`AssetLoader` registers the new asset. The existing job and schedule then
include it.

---

## Module Structure

```
sharkninja/sfcc_inventory_dtc/
|-- __init__.py
|-- _constants.py              # Schema, S3 prefix, file and table names
|-- assets.py                  # One asset per country per channel
|-- definitions.py             # Wires the assets into the job and hourly schedule
|-- sfcc_inventory_dtc.md
|-- sql/
    |-- alter_table_add_loaded_at.sql   # One-time _LOADED_AT migration
```

The load logic is in a shared module that `sharkninja/sfcc_inventory_emea/`
also uses:

```
sharkninja/sfcc_inventory_common/
|-- __init__.py
|-- inventory_loader.py        # RegionLoadSpec + load_region_inventory()
```

`inventory_loader.RegionLoadSpec` is the full interface between a domain module
and the loader.

It sets the source bucket, the S3 prefix, the file name, the schema, the table,
and whether the loader adds `_LOADED_AT`.
