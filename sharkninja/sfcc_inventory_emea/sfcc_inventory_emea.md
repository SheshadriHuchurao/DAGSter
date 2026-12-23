# SFCC Inventory EMEA

A Dagster pipeline that loads Salesforce Commerce Cloud (SFCC) EMEA inventory
exports from S3 into the `SFCC_INVENTORY_EMEA` schema in Snowflake.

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
| Storefront (DTC) | `export-inventory_{CC}-SharkNinja.csv` | `{CC}_INVENTORY` | AT, BE, CZ, DE, DK, ES, FR, GB, HU, IT, NL, NO, PL, PT, SE (15) |
| TikTok Shop marketplace | `export-inventory-marketplace_{CC}-SharkNinja.csv` | `TIKTOK_{CC}_INVENTORY` | AT, BE, DE, ES, FR, GB, IT, NL (8) |

### Data Sources

| Source | Location | Description |
|--------|----------|-------------|
| SFCC inventory export | S3 prefix `data/sfcc_inventory_emea/prod/` | One full-snapshot CSV per country per channel |

### Source File Cadence

**No stored history shows when SFCC writes the files.** These facts are from
2026-10-06:

- SFCC overwrites each file at the same object key. Only the contents and
  `LastModified` change.
- The bucket never had S3 versioning. S3 has only the latest copy of each file,
  with no earlier drop times.
- The Snowflake tables keep no history either. Each run replaces the table, so
  `_LOADED_AT` and `CURRENT_DATE_TIME` show only the latest load.
- A multi-week check that groups loads by date is therefore not possible.
- The 2026-10-06 checks found two drops: 15:43 to 15:45 UTC and 16:47 to 16:49
  UTC.
- Each drop rewrote all 18 files in about two minutes.
- SFCC writes the files more than once a day. The checks did not find the exact
  frequency.
- In the three sampled files (GB, BE, and NL marketplace), all rows have the
  same `CURRENT_DATE_TIME` value.
- That value is the export time with a `-0400` UTC offset, for example
  `2026-10-06T12:49:22-0400`.
- The export time is a few seconds before the `LastModified` time of the file.

On 2026-10-27, the prefix had 23 files. All 23 files had a `LastModified` time
from 15:48 to 15:50 UTC.

SFCC controls the drop time. The drop time is unknown, so the job runs
**hourly**.

An unchanged file is safe to load again. The load replaces the table without
changing the business columns. Only `_LOADED_AT` changes.

After a run, compare the export time in the data with the load time to check
freshness:

```sql
select max(current_date_time) as exported_at, max(_loaded_at) as loaded_at
from data_lake.sfcc_inventory_emea.tiktok_be_inventory;
```

### CSV Format

On 2026-10-06, a header comparison showed that all 18 files have the same 14
columns.

On 2026-10-27, a header check of the 5 new files (AT, CZ, HU, PT storefront
and AT marketplace) showed the same 14 columns.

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

The list above shows the columns on 2026-10-06. The code does not enforce it.

---

## Architecture

No asset depends on another asset. The asset graph has 23 nodes. It has no edges.

`_build_country_asset()` in `assets.py` makes one asset for each entry in the
two country maps in `_constants.py`.

Each asset does the full S3 -> Snowflake load for one file.

The asset graph, with one representative node for each channel:

```mermaid
flowchart LR
  subgraph storefront["Storefront channel"]
    store["sfcc_inventory_emea_{cc}<br/>x15: AT BE CZ DE DK ES FR GB HU IT NL NO PL PT SE"]
  end
  subgraph marketplace["TikTok Shop marketplace channel"]
    tiktok["sfcc_inventory_emea_tiktok_{cc}<br/>x8: AT BE DE ES FR GB IT NL"]
  end
```

The 23 assets, by country:

| Country | Storefront asset | TikTok Shop marketplace asset |
|---------|------------------|-------------------------------|
| AT | `sfcc_inventory_emea_at` | `sfcc_inventory_emea_tiktok_at` |
| BE | `sfcc_inventory_emea_be` | `sfcc_inventory_emea_tiktok_be` |
| CZ | `sfcc_inventory_emea_cz` | None |
| DE | `sfcc_inventory_emea_de` | `sfcc_inventory_emea_tiktok_de` |
| DK | `sfcc_inventory_emea_dk` | None |
| ES | `sfcc_inventory_emea_es` | `sfcc_inventory_emea_tiktok_es` |
| FR | `sfcc_inventory_emea_fr` | `sfcc_inventory_emea_tiktok_fr` |
| GB | `sfcc_inventory_emea_gb` | `sfcc_inventory_emea_tiktok_gb` |
| HU | `sfcc_inventory_emea_hu` | None |
| IT | `sfcc_inventory_emea_it` | `sfcc_inventory_emea_tiktok_it` |
| NL | `sfcc_inventory_emea_nl` | `sfcc_inventory_emea_tiktok_nl` |
| NO | `sfcc_inventory_emea_no` | None |
| PL | `sfcc_inventory_emea_pl` | None |
| PT | `sfcc_inventory_emea_pt` | None |
| SE | `sfcc_inventory_emea_se` | None |

The data flow in one asset run:

```mermaid
sequenceDiagram
    participant SFCC as SFCC export
    participant S3 as S3 drop prefix
    participant DG as Dagster asset
    participant SF as Snowflake SFCC_INVENTORY_EMEA

    SFCC->>S3: overwrite the country CSV at the same key
    DG->>S3: get_object
    S3-->>DG: CSV bytes
    Note over DG: read_csv as strings, upper-case headers, replace - with _, add _LOADED_AT
    DG->>SF: CREATE SCHEMA IF NOT EXISTS
    DG->>SF: write_pandas with overwrite, a full replace with no unique key
    Note over SF: storefront assets write CC_INVENTORY, e.g. BE_INVENTORY. TikTok assets write TIKTOK_CC_INVENTORY, e.g. TIKTOK_BE_INVENTORY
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
- **`_LOADED_AT` becomes NOT NULL.** `write_pandas` creates it as nullable. All
  rows have a value, so an `ALTER TABLE` sets it to NOT NULL.

If an S3 file is missing, its asset fails with `FileNotFoundError`. If the table
exists, it keeps the data from the last successful load.

A missing file does not stop the other 22 assets.

---

## Snowflake Tables

All tables are in the `SFCC_INVENTORY_EMEA` schema. The loader creates the
schema if it does not exist.

Each table has a `_LOADED_AT TIMESTAMP_TZ NOT NULL` audit column. Each load is a
full replace.

| Country | Storefront table | TikTok Shop marketplace table |
|---------|------------------|-------------------------------|
| AT | `AT_INVENTORY` | `TIKTOK_AT_INVENTORY` |
| BE | `BE_INVENTORY` | `TIKTOK_BE_INVENTORY` |
| CZ | `CZ_INVENTORY` | None |
| DE | `DE_INVENTORY` | `TIKTOK_DE_INVENTORY` |
| DK | `DK_INVENTORY` | None |
| ES | `ES_INVENTORY` | `TIKTOK_ES_INVENTORY` |
| FR | `FR_INVENTORY` | `TIKTOK_FR_INVENTORY` |
| GB | `GB_INVENTORY` | `TIKTOK_GB_INVENTORY` |
| HU | `HU_INVENTORY` | None |
| IT | `IT_INVENTORY` | `TIKTOK_IT_INVENTORY` |
| NL | `NL_INVENTORY` | `TIKTOK_NL_INVENTORY` |
| NO | `NO_INVENTORY` | None |
| PL | `PL_INVENTORY` | None |
| PT | `PT_INVENTORY` | None |
| SE | `SE_INVENTORY` | None |

The TikTok marketplace files have the same columns as the storefront files.
SFCC produces them for a different sales channel.

Separate tables identify the sales channel for downstream users.

---

## Jobs and Schedules

| Job | Assets | Schedule (UTC) | Cron |
|-----|--------|----------------|------|
| `sfcc_inventory_emea_all` | All 23 | Hourly, on the hour | `0 * * * *` |

The schedule uses `default_status=env_id.default_schedule_status`. It is
`STOPPED` in DEV. It is `RUNNING` in STG/PROD.

To add a country, add an entry to `COUNTRY_FILES` or `TIKTOK_COUNTRY_FILES` in
`_constants.py`.

The factory makes the asset. `AssetLoader` registers it. The existing job and
schedule then include it.

You do not need a new job, schedule, or SQL file.

---

## Module Structure

```
sharkninja/sfcc_inventory_emea/
|-- __init__.py
|-- _constants.py              # Schema, S3 prefix, country -> (file, table) maps
|-- assets.py                  # Asset factory; one asset per country per channel
|-- definitions.py             # Wires assets into the job and hourly schedule
|-- sfcc_inventory_emea.md
```

The load logic is in a shared module that `sharkninja/sfcc_inventory_dtc/` also
uses:

```
sharkninja/sfcc_inventory_common/
|-- __init__.py
|-- inventory_loader.py        # RegionLoadSpec + load_region_inventory()
```

`inventory_loader.RegionLoadSpec` is the full interface between a domain module
and the loader.

It sets the source bucket, the S3 prefix, the file name, the schema, the table,
and whether the loader adds `_LOADED_AT`.
