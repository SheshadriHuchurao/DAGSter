# Third Party Logistics

Dagster pipelines that ingest inventory, cycle count, adjustment and activity reports from every 3PL warehouse partner (UNIS, GXO/MEMGXO, Barrett, Universal, Motivational, Metro) into the `third_party_logistics` Snowflake schema.

---

## Overview

Independent per-partner pipelines sharing one shape: a 3PL drops a file on an SFTP site, a sensor notices it, and it is normalized, gzipped, uploaded to S3 and copied into Snowflake. Several partners are mid-migration: the deprecated pipeline still writes the original table while a `_migrated` chain runs in parallel to replace it.

### Data Sources

| Pipeline | Source | SFTP Path(s) | Description |
|----------|--------|---------------|-------------|
| UNIS cycle count (`dlt`, deprecated) | UNIS SFTP (`usftp.sharkninja.com`) | `/CycleCount` | Legacy `dlt`-based load into `UNIS_CYCLECOUNT` |
| UNIS inventory (`_2`) | UNIS SFTP | `/Inventory` | Hand-rolled load into `UNIS_INVENTORY_2` |
| UNIS cycle count / inventory (`_migrated`) | UNIS SFTP | `/CycleCount`, `/Inventory` (+ their `/Archive` folders) | Per-report factory-built chain; parallel run against the deprecated tables |
| GXO (`_migrated`) | GXO/MEMGXO shared SFTP (`usftp.sharkninja.com`) | `/Received` (+ `/Archive/...`) | Inventory, cycle count, adjustment, activity reports for the GXO site |
| MEMGXO (`_migrated`) | GXO/MEMGXO shared SFTP | `/Received` (+ `/Archive/MEMGXO/...`) | Same four reports for the MEMGXO site; source has been dormant since 2025-02-17 |
| Barrett cycle count | Shared SFTP (`caftp.sharkninja.com`) | `/barrett/CycleCount` | Weekly full-folder reload, no archiving allowed |
| Barrett inventory (`_2`) | Shared SFTP | `/barrett` (+ `/archive/Barrett_Archive`) | `2350_InventorySync_*.csv` drops |
| Universal (`dlt`) | Shared SFTP | `/Universal`, `/Universal/CycleCount` | Legacy `dlt`-based load |
| Universal cycle count / inventory (`_migrated`) | Shared SFTP | `/Universal[/CycleCount]`, then `/archive/Universal_Archive[/CycleCount]` | Per-report chain; every file of a date loads as its own object |
| Motivational inventory (`_2`) | Shared SFTP | `/motivational/Inventory` (`.txt`) | Pallet-level inventory into `MOTIVATIONAL_INVENTORY_2` |
| Motivational cycle count / inventory (`_migrated`) | Shared SFTP | `/motivational/CycleCount`, `/motivational/Inventory` (`.csv`) (+ archive folders) | Per-merchant, per-report factory-built chain |
| Metro D2C / retail cycle count, inventory (`_migrated`) | Shared SFTP | `/metro/CycleCount`, `/metro/Inventory` (+ `/archive/Metro_Archive/...`) | Every file of a date is loaded; source has stopped delivering |

### Source File Cadence

- GXO/MEMGXO: delivered 08:53 UTC daily and moved out of `/Received` within hours, so the backstops read the archive. MEMGXO has been dormant since 2025-02-17.
- UNIS: the deprecated pipelines empty the inbox within minutes, so `_migrated` also reads `/Archive`.
- Motivational: a file is named for the day it covers and lands the next morning.
- Metro: as Motivational, but a cycle count date can have several files. The source has stopped delivering.
- Universal: inventory daily at about 10:00 UTC, cycle count weekdays at about 22:00 UTC, each named for the day it lands.
- Barrett cycle count: the whole folder is reloaded every run.

---

## Architecture

### `_migrated` report chain (UNIS, GXO/MEMGXO, Motivational, Metro, Universal)

```mermaid
flowchart LR
    local["<report>_local (SFTP download)"] --> gz["<report>_gzipped (normalize + gzip CSV)"]
    gz --> s3["<report>_in_s3_bucket"]
    s3 --> sf["<report>_snowflake_table (replace the partition's rows; Metro replaces per file)"]
```

One chain per report: UNIS 2, GXO and MEMGXO 4 each, Motivational 2, Metro 3, Universal 2. Motivational is partitioned by `date` x `merchant_id`; the rest by date. Metro and Universal upload each file of a date as its own object, so `_file_name` names the file a row came from.

### Barrett cycle count (full-folder reload, unpartitioned)

```mermaid
flowchart LR
    subgraph Extract
        bcc_local["barrett_cyclecount_local (download whole folder)"]
    end
    subgraph Land
        bcc_csv["barrett_cyclecount_csv (read CC Report sheet)"]
        bcc_gz["barrett_cyclecount_gzipped"]
    end
    subgraph Load
        bcc_s3["barrett_cyclecount_in_s3_bucket"]
        bcc_sf["barrett_cyclecount_snowflake_table (COPY + INSERT OVERWRITE)"]
    end

    bcc_local --> bcc_csv --> bcc_gz --> bcc_s3 --> bcc_sf
```

An asset check, `barrett_cyclecount_columns_are_declared`, runs against `barrett_cyclecount_csv`'s output.

### Legacy per-partner chains (Barrett inventory, Motivational inventory, UNIS inventory)

```mermaid
flowchart LR
    subgraph Extract
        arch["<partner>_archived (moves prior delivery to /archive)"]
        local["<partner>_local (SFTP download)"]
    end
    subgraph Land
        gz["<partner>_gzipped"]
    end
    subgraph Load
        s3["<partner>_in_s3_bucket"]
        sf["<partner>_snowflake_table (COPY INTO, append)"]
    end

    arch --> local --> gz --> s3 --> sf
```

Applies, with the `_archived` asset present, to `barrett_inventory_*`, `motivational_inventory_*` and `unis_inventory_*` (writing `BARRETT_INVENTORY_2`, `MOTIVATIONAL_INVENTORY_2`, `UNIS_INVENTORY_2`).

### Legacy `dlt` pipelines (UNIS cycle count, Universal)

```mermaid
flowchart LR
    subgraph Extract
        src["unis_source / universal_source (dlt SFTP filesystem source)"]
    end
    subgraph Load
        dlt_asset["unis_assets / universal_assets (dlt_assets, COPY INTO UNIS_CYCLECOUNT / Universal tables)"]
    end
    subgraph Publish
        archive["_archive (moves the read file to /Archive)"]
    end

    src --> dlt_asset --> archive
```

`unis_assets` (group `unis`) and `universal_assets` (group `universal`) are `dagster-dlt` multi-assets; each is one Dagster asset internally fanning out over the files `dlt` reads.

### Source -> S3 -> Snowflake data flow (shared shape)

```mermaid
flowchart LR
    sftp["3PL SFTP drop"] --> local["local download (age-gated, per-run directory)"]
    local --> csv["normalized CSV (typed as text, header renamed to declared column list)"]
    csv --> gz["deterministic gzip (mtime=0)"]
    gz --> s3["S3 object under the data set's partition prefix"]
    s3 --> copy["Snowflake DELETE scope + COPY INTO ... FORCE, one transaction"]
    copy --> table["partitioned table"]
```

The GXO, MEMGXO, UNIS, Motivational and Universal `_migrated` loads replace their partition's rows through `_sftp_family.Replacement` (Universal cycle count only the rows of the files it loads), so a re-run, a changed resend or a backfill over loaded dates replaces rows rather than duplicating them. The DDL runs first; then one transaction deletes the rows a literal scope on the stored file name selects (`STARTSWITH` a stem and date, or `IN` the names loaded; sargable, and never a join to the stage, so an empty file clears its scope), copies each file with `FORCE = TRUE`, and commits (`delete_partition_rows.sql`, `copy_partition_file.sql`, `commit_partition_rows.sql`). Any failure rolls it back. Snowflake prunes on the prefix only where names first differ within about their first 32 characters. Metro does not use `Replacement`; it keeps its own per-file replace (`replace_metro_files.sql`).

Each family declares only its scope:

- GXO and MEMGXO (`file_name`), UNIS and Universal inventory (`_file_name`): the report's stem and the partition's date.
- Motivational: the merchant's stem and the date.
- Universal cycle count: the names of the files being loaded, because a date can hold two different batches.
- Metro, outside `Replacement`: the files being loaded and any name they last loaded under (`replace_metro_files.sql`); a loaded file no longer on the SFTP site keeps its rows and fails `loaded_files_are_delivered`.

Barrett cycle count instead uses `INSERT OVERWRITE`.

Every replacing load logs its files, their S3 objects, the table as `DATABASE.SCHEMA.TABLE` resolved from the session, and the rows deleted and loaded as Snowflake reports them, with a warning when the partition is left empty or smaller. Its materialization metadata carries `source_files`, `s3_objects`, `table`, `partition_key`, `scope`, `rows_deleted`, `rows_loaded` and `net_rows`.

Load decisions:

- A date with several deliveries of one report loads only the latest: a resend, or the last intraday snapshot, the day's final state (for Universal inventory, the newest of the inbox and the archive). Metro and Universal cycle count load every file of a date.
- UNIS `email_backup_*` inventory files, identical copies of the day's file, are skipped; the report's date pattern never reads them.
- Motivational stores an archived file under the name it was delivered as, without the `-<yyyymmddhhmmss>` suffix the archive adds. Universal's archive keeps the delivered name.
- UNIS inventory's placeholder rows (`legacy_backfill_<load date>`) sit before its first partition, and no scope matches their name.
- UNIS cycle count files named off the pattern (e.g. `comparisonReport_2026_03-13`, `comparisonRepot_…`) are loaded by SQL from the `dlt` table; no partition's scope matches their names.
- Landing stays raw: `''` and NULL are normalized in dbt.

Each `_migrated` sensor requests one partition a tick, the oldest whose run key is unspent. The Motivational, Universal and Metro backstops request every partition in their window still to load, so a failed one never ages out unrecovered. The UNIS backstop requests only the oldest unloaded partition with a delivery in its window, one a tick, and the GXO and MEMGXO backstops only the tick's own date, so a failure older than that is left to a backfill. Each request replaces only its own partition's scope. Every sensor and backstop skips while a run of its account's jobs is queued or in flight. That keeps a table's automated loads apart in practice, but it is a check before launch, not a lock: a sensor tick and a backstop evaluated in the same few seconds, before either run exists, can both launch, even for the same partition, and ad-hoc materializations and backfills are not checked at all. Run a backfill one partition at a time. Only a deployment-side limit (a limit of 1 on the account pools, or a run tag concurrency limit) makes an overlap impossible; that is a follow-up, not configured here.

---

## Snowflake Tables

| Table | Partner | Load Mode | Status |
|-------|---------|-----------|--------|
| `UNIS_CYCLECOUNT` | UNIS | Append (`dlt`) | Deprecated; largely NULL due to a header mismatch |
| `UNIS_INVENTORY` | UNIS | Append (hand-rolled) | Deprecated |
| `UNIS_INVENTORY_2` | UNIS | Append | Active |
| `UNIS_CYCLECOUNT_MIGRATED` | UNIS | Replace per daily partition | Parallel run |
| `UNIS_INVENTORY_MIGRATED` | UNIS | Replace per daily partition | Parallel run |
| `GXO_INVENTORY_MIGRATED`, `GXO_CYCLECOUNT_MIGRATED`, `GXO_ADJUSTMENT_MIGRATED`, `GXO_ACTIVITY_MIGRATED` | GXO | Replace per daily partition | Parallel run |
| `MEMGXO_INVENTORY_MIGRATED`, `MEMGXO_CYCLECOUNT_MIGRATED`, `MEMGXO_ADJUSTMENT_MIGRATED`, `MEMGXO_ACTIVITY_MIGRATED` | MEMGXO | Replace per daily partition | Parallel run; source dormant since 2025-02-17 |
| `BARRETT_CYCLECOUNT` | Barrett | Full replace (`INSERT OVERWRITE`) | Active |
| `BARRETT_INVENTORY_2` | Barrett | Append | Active |
| `MOTIVATIONAL_INVENTORY_2` | Motivational | Append | Active (per user notes: orphaned, all consumers now read `_2`) |
| `MOTIVATIONAL_CYCLECOUNT_MIGRATED`, `MOTIVATIONAL_INVENTORY_MIGRATED` | Motivational | Replace per date+merchant partition | Parallel run |
| `METRO_D2C_CYCLECOUNT_MIGRATED`, `METRO_RTL_CYCLECOUNT_MIGRATED`, `METRO_INVENTORY_MIGRATED` | Metro | Replace per delivered file, daily partition | Replaces `METRO_D2C_CYCLECOUNT`, `METRO_RTL_CYCLECOUNT`, `METRO_INVENTORY` |
| Universal tables (named by `dlt`, dataset `third_party_logistics`) | Universal | Append (`dlt`) | Active |
| `UNIVERSAL_INVENTORY_MIGRATED`, `UNIVERSAL_CYCLECOUNT_MIGRATED` | Universal | Replace per daily partition (inventory by date, cycle count by file) | Parallel run |

Each `_migrated` table holds the same fields as its deprecated table, so the parallel run is a row-for-row comparison.

---

## Jobs and Schedules

| Job | Schedule (UTC) | Cron | Notes |
|-----|----------------|------|-------|
| `third_party_logistics_barrett_cyclecount` | Sensor (5 min) + 13:30 backstop | `30 13 * * *` | Full-folder reload; schedule and sensor both skip if a run is already in flight |
| `barrett_inventory_2` | Sensor (5 min) only | - | No backstop schedule |
| `third_party_logistics_gxo` | Sensor (5 min) + 14:00 backstop | `0 14 * * *` | Serialized against `memgxo` via `_skip_reason_if_either_site_runs`; `in_process_executor` |
| `third_party_logistics_memgxo` | Sensor (5 min) + 14:30 backstop | `30 14 * * *` | Source dormant since 2025-02-17; sensor expected to skip indefinitely |
| `motivational_inventory_2` | Sensor (5 min) only | - | No backstop schedule |
| `unis_inventory_2` | Sensor (15 min) only | - | No backstop schedule |
| `unis_cyclecount` | Sensor (5 min) + 13:00 backstop | `0 13 * * *` | `dlt`-based, deprecated |
| `third_party_logistics_unis_cyclecount_migrated` | Sensor (5 min) + 15:00 backstop | `0 15 * * *` | Serialized against `unis_inventory_migrated` |
| `third_party_logistics_unis_inventory_migrated` | Sensor (5 min) + 15:30 backstop | `30 15 * * *` | Serialized against `unis_cyclecount_migrated` |
| `universal_inventory` | Sensor (5 min) + 13:00 backstop | `0 13 * * *` | `dlt`-based |
| `third_party_logistics_motivational_cyclecount_migrated` | Sensor (5 min) + 16:00 backstop | `0 16 * * *` | Skips while any caftp-account job runs (Motivational, Metro, Universal) |
| `third_party_logistics_motivational_inventory_migrated` | Sensor (5 min) + 16:30 backstop | `30 16 * * *` | Skips while any caftp-account job runs (Motivational, Metro, Universal) |
| `third_party_logistics_metro_d2c_cyclecount_migrated` | Sensor (5 min) + 17:00 backstop | `0 17 * * *` | STOPPED by default everywhere; skips while any caftp-account job runs (Motivational, Metro, Universal) |
| `third_party_logistics_metro_rtl_cyclecount_migrated` | Sensor (5 min) + 17:30 backstop | `30 17 * * *` | STOPPED by default everywhere; skips while any caftp-account job runs (Motivational, Metro, Universal) |
| `third_party_logistics_metro_inventory_migrated` | Sensor (5 min) + 18:00 backstop | `0 18 * * *` | STOPPED by default everywhere; skips while any caftp-account job runs (Motivational, Metro, Universal) |
| `third_party_logistics_universal_inventory_migrated` | Sensor (5 min) + 18:30 backstop | `30 18 * * *` | Skips while any caftp-account job runs (Motivational, Metro, Universal) |
| `third_party_logistics_universal_cyclecount_migrated` | Sensor (5 min) + 23:30 backstop | `30 23 * * *` | Skips while any caftp-account job runs (Motivational, Metro, Universal) |

Metro's, Motivational's and Universal's `_migrated` downloads take the `caftp_sftp` pool, GXO's and MEMGXO's `gxo_sftp` and UNIS's `unis_sftp`; Barrett, the dlt `universal_assets` and `motivational_inventory_2` take none. A pool limits nothing until the deployment sets a limit. Each caftp family registers its jobs with `_sftp_automation.register_account_jobs`, and its sensors and backstops skip while any job on that account runs. Backstops are staggered half an hour apart so partners sharing an SFTP account do not read it at once (`unis_cyclecount` and `universal_inventory` still share 13:00). A backstop exists because a sensor's run key is spent on request, so a failed run is never re-requested by the sensor.

### Partitions and Backfill

- GXO: daily, `end_offset=1`, from 2024-10-11, the earliest delivery date the deprecated tables' rows carry (MEMGXO from 2023-09-16, which already covers its own).
- UNIS: daily, `end_offset=1`; inventory from 2025-01-29 (the archive's first date), cycle count from 2025-06-24 (the first file in the current layout).
- Motivational: `date` (daily from 2024-05-30) x `merchant_id` (each report's own merchants).
- Universal: daily, `end_offset=1`, from 2024-10-11, the earliest date the deprecated tables' rows carry; the archive holds inventory from 2016 and cycle count from 2022.
- Metro: daily from 2024-10-01, so the deprecated tables' history can be backfilled. A date without a file skips the chain rather than failing. A file added or resent for a loaded date (a new name, size or mtime) changes the sensor's run key, so the date loads again; archiving one does not.
- Barrett inventory / UNIS inventory (`_2`): keyed on the delivery timestamp.
- Barrett cycle count: unpartitioned.

Each `_migrated` sensor and backstop looks back at most 7 days, so moving a start date back never makes a tick request history; that is a backfill's. A backstop re-requests partitions in that window whose delivery has not loaded (Metro and Universal: whose files changed since), as described above for each family. A past date can be backfilled because the loads also read the archive.

---

## Module Structure

```
sharkninja/third_party_logistics/
|-- __init__.py
|-- _common.py                       # Shared Barrett-family partition helpers
|-- _constants.py                    # Domain name, UNIS/GXO/MEMGXO/Barrett configs and constants
|-- _sftp_automation.py              # Sensor/backstop helpers and the per-account job registry and guard
|-- _unis_migrated_automation.py     # Jobs, sensors and schedules for the two UNIS _migrated reports
|-- definitions.py                   # Wires the legacy + GXO/MEMGXO/Barrett/Universal/UNIS Definitions
|-- assets/
|   |-- __init__.py
|   |-- _gxo_family.py               # Shared GXO/MEMGXO asset-chain factory
|   |-- _report_columns.py           # Column normalization and drift check
|   |-- _sftp_family.py              # Shared _in_s3_bucket / _snowflake_table asset factory (one file a partition, or a family's own uploads and load) and the replace-by-scope load
|   |-- _sftp_report_chain.py        # Whole asset chain for one CSV report (Motivational)
|   |-- _unis_family.py              # Shared UNIS _migrated asset-chain factory
|   |-- barrett_cyclecount.py        # Barrett cycle count assets (full-folder reload)
|   |-- barrett_cyclecount_checks.py # Asset check for barrett_cyclecount_csv
|   |-- barrett_inventory.py         # Barrett inventory (_2) assets
|   |-- gxo_assets.py                # GXO site's four report chains
|   |-- memgxo_assets.py             # MEMGXO site's four report chains
|   |-- motivational_inventory.py    # Motivational inventory (_2) assets
|   |-- unis_assets.py               # Deprecated dlt-based UNIS cycle count pipeline
|   |-- unis_assets_migrated.py      # UNIS _migrated report chains (both reports)
|   |-- unis_inventory.py            # UNIS inventory (_2) assets
|   |-- universal_assets.py          # Deprecated dlt-based Universal pipeline
|-- families/
|   |-- __init__.py                  # FAMILY_DEFINITIONS registry
|   |-- motivational/
|       |-- _constants.py            # Report configs
|       |-- partitions.py            # date x merchant partitions and S3 layout
|       |-- deliveries.py            # Finding a delivery on the SFTP site
|       |-- report.py                # Reading a delivered CSV
|       |-- assets.py                # The two report chains
|       |-- jobs.py / sensors.py / schedules.py
|       |-- definitions.py
|   |-- metro/
|       |-- _constants.py            # Report configs, header shapes and renames
|       |-- partitions.py            # Daily partitions and one S3 object per file
|       |-- deliveries.py            # Inbox and archive listing, deduplicated by name
|       |-- report.py                # Reading a delivered CSV as the deprecated load did
|       |-- loads.py                 # What a date last loaded
|       |-- assets.py                # The three report chains
|       |-- jobs.py / sensors.py / schedules.py
|       |-- definitions.py
|   |-- universal/                   # Same layout as motivational/
|-- sql/
    |-- create_table_*.sql           # One DDL script per Snowflake table
    |-- overwrite_barrett_cyclecount.sql
    |-- delete_partition_rows.sql / copy_partition_file.sql / commit_partition_rows.sql  # The replace-by-scope transaction
    |-- replace_metro_files.sql
    |-- select_current_schema.sql    # The session's database and schema, for the logged table name
```

New partners go under `families/`, each a package with its own `Definitions`.

---
