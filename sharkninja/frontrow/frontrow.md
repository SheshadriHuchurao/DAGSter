# FrontRow

Dagster pipeline for ingesting FrontRow's daily Parquet drops from the SFTP S3 bucket into the `FRONTROW` schema in Snowflake.

---

## Overview

FrontRow (MediaIQ) sends five datasets for each zone as daily Parquet files. The folder structure is the same in both zones, which gives ten feeds.

| Zone | Region |
|------|--------|
| `shark_ninja` | EU, and also AE and SA |
| `shark_ninja_na` | North America: US, CA and MX |

- A file is named for its report date and holds that one date.
- FrontRow restates a date with a new copy of that file. The eight dated feeds upsert on a business key. They then delete the rows the new copy dropped.
- The two `asin_sku` feeds are full snapshots. Each run replaces the whole table.
- `COPY INTO` runs without `FORCE`. Snowflake skips a file it has loaded and reloads a file the vendor has rewritten. The bucket drives the load.

### Data Sources

Bucket `sftp-us-east-1-007705616933`, all prefixes under `frontrow-prod/`. The vendor's sibling `one-off-test/` folders hold different data, so every stage points at an exact dataset directory and never at a zone root.

- A 0-byte object sits at the key `frontrow-prod/shark_ninja_na/daily-media-and-sales/dsp-asin-perf/`. A person made it, not the vendor.
- `LIST` on the stage does not report it today. To make that a rule of the loader, `copy_into_landing.sql` carries `PATTERN = '.*[.]parquet'`.
- Every dataset sends Parquet files only, so the pattern keeps the files of the other feeds. An operator must still delete the object from S3.

| Feed | Zone | S3 prefix | Business key | Description |
|------|------|-----------|-----------|-------------|
| `eu_media` | `shark_ninja` | `frontrow-prod/shark_ninja/daily-media-and-sales/media` | `report_date, asin_marketplace, campaign_type` | DSP and Sponsored Ads performance per ASIN, marketplace and campaign type per day |
| `eu_sales` | `shark_ninja` | `frontrow-prod/shark_ninja/daily-media-and-sales/sales` | `report_date, asin_marketplace` | Retail / Manufacturer performance per ASIN and marketplace per day - ordered and shipped units, revenue, glance views |
| `eu_currency_rates` | `shark_ninja` | `frontrow-prod/shark_ninja/daily-media-and-sales/currency-rates` | `report_date, currency_pair` | Daily EUR-to-local exchange rates used to convert the `_EUR` measures back to their original currency |
| `eu_dsp_asin_perf` | `shark_ninja` | `frontrow-prod/shark_ninja/daily-media-and-sales/dsp-asin-perf` | `report_date, order_id, line_item_id, asin, conversion_type` | Amazon DSP performance for each report date, order, line item, ASIN and conversion type |
| `eu_asin_sku` | `shark_ninja` | `frontrow-prod/shark_ninja/daily-media-and-sales/products` | `asin_marketplace` | Product dimension mapping ASIN to SKU per marketplace, with brand and category attributes. Full snapshot, no history |
| `na_media` | `shark_ninja_na` | `frontrow-prod/shark_ninja_na/daily-media-and-sales/media` | `report_date, asin_marketplace, campaign_type` | As `eu_media`, for US / CA / MX |
| `na_sales` | `shark_ninja_na` | `frontrow-prod/shark_ninja_na/daily-media-and-sales/sales` | `report_date, asin_marketplace` | As `eu_sales`, for US / CA / MX |
| `na_currency_rates` | `shark_ninja_na` | `frontrow-prod/shark_ninja_na/daily-media-and-sales/currency-rates` | `report_date, currency_pair` | Identical content to `eu_currency_rates`; FrontRow ships a copy in each zone |
| `na_dsp_asin_perf` | `shark_ninja_na` | `frontrow-prod/shark_ninja_na/daily-media-and-sales/dsp-asin-perf` | `report_date, order_id, line_item_id, asin, conversion_type` | As `eu_dsp_asin_perf`, for US / CA / MX |
| `na_asin_sku` | `shark_ninja_na` | `frontrow-prod/shark_ninja_na/daily-media-and-sales/products` | `asin_marketplace` | As `eu_asin_sku`, for US / CA / MX |

`COPY INTO` writes the key columns and the full `raw_data` VARIANT. Each key column reads one Parquet field.

| Column | Parquet field | Feeds |
|--------|---------------|-------|
| `report_date` | `$1:DataDate` | All dated feeds |
| `asin_marketplace` | `$1:ASINMP` | media, sales, products |
| `campaign_type` | `$1:"Campaign Type"` | media |
| `currency_pair` | `$1:currency_pair` | currency-rates |
| `order_id` | `$1:orderId` | dsp-asin-perf |
| `line_item_id` | `$1:lineItemId` | dsp-asin-perf |
| `asin` | `$1:asin` | dsp-asin-perf |
| `conversion_type` | `$1:conversionType` | dsp-asin-perf |

#### The DSP grain

- The DSP key is the whole line-item grain. `report_date, advertiser, asin, country` looks like the natural key, but it is not unique.
- That coarse grain leaves 730,537 duplicate rows in the NA export. The MERGE `QUALIFY` would keep one row for each key and report nothing.

#### How to read the DSP columns

| Column | What to know |
|--------|--------------|
| `asin` | Holds the literal `Unallocated` when the vendor cannot attribute the spend. 26,754 rows in EU, 3,127 in NA, all at zero cost |
| `advertiser_name` | The spelling is not consistent between rows. Use `advertiserId` |
| `conversionType` | Two values: `Promoted` and `Brand halo` |
| `allocatedCost` | 0 on every `Brand halo` row. See below |

- The vendor splits the cost of a line item evenly across its N `Promoted` rows. Each row holds cost/N, so the N rows add up to the total.
- Use a plain `SUM(allocatedCost)` over every row. Do not remove duplicates first.
- We compared that sum with the media feed DSP cost. The two agree to 0.00%.
- The comparison groups by zone, report date and currency. It covers 5 dates and 7 currencies.
- The media feed has no advertiser column, so we cannot compare by advertiser.
- The vendor claims the numbers agree for each advertiser and day. We did not test that claim.

### Source File Cadence

Measured from S3 object `LastModified` across the full `frontrow-prod/` prefix (2,338 objects) as part of the GDPM-8764 analysis, which is written up on the GDPM-8764 ticket rather than in this repository. Last verified 2026-08-11.

- Both zones write all of their datasets together in a single nightly run: EU around 01:00-01:22 ET, NA around 05:00-05:04 ET. That is what the 05:30 ET schedule clears.
- A normal day delivers one new file per dated dataset (media, sales, currency-rates). The report date it carries is the run date minus roughly 30 days, so the feeds run about a month behind.
- The `products` feeds are a single `full.parquet` snapshot per zone with no history, rewritten daily at the same time as the dated feeds.
- `dsp-asin-perf` arrived first on 2026-11-06. It sent its whole 30-day window at once: report dates 2026-10-07 to 2026-11-05, in both zones.
- There is no `dsp-asin-perf` history before that window.
- The newest `dsp-asin-perf` file often holds a header and no rows. `2026-11-05.parquet` held zero rows in both zones. That is not a failure.
- The vendor rewrites the whole 30-day window on every pass. This feed reloads 30 files for each zone on every run.
#### Delivery times

The vendor writes every dataset of a zone in one pass. These are the NA write times on 2026-11-06, in UTC.

| Dataset | First write | Last write |
|---------|-------------|------------|
| `products` | 07:00:57 | 07:00:57 |
| `media` | 07:01:16 | 07:01:22 |
| `sales` | 07:01:57 | 07:02:01 |
| `currency-rates` | 07:02:24 | 07:02:26 |
| `dsp-asin-perf` | 07:02:52 | 07:04:53 |

- `dsp-asin-perf` belongs to that pass. It is not a job of its own.
- S3 versioning holds one version of each of its 30 objects, so 2026-11-06 is the only delivery we have seen.
- The blocking `is_fresh` check keeps the shared `MAX_DAYS_STALE` of 3. This feed gets no grace period.
- If this dataset stops while the rest of the pass writes, the run must fail.
- Read the check again if the first week shows any cadence but daily.

- A restatement arrives by overwriting that report date's file in place, never by appearing inside a later file. Zero of 1,552 files scanned held more than one `DataDate`, and none disagreed with its own filename.
- Bulk re-exports happen and can be large: 547 EU plus 150 NA files were rewritten on 2026-08-10, and the whole media history was re-exported on 2026-08-11 to fix duplicate DSP rows at source.
- Empty files are normal and are not a failure: `na_media` was empty for 13 consecutive report dates in February 2026, and the newest one or two report dates of a feed are routinely incomplete. Treat them as provisional and do not alert on them.
- Cheapest health check: the prefix must keep delivering. Two clear days with no new or restated file anywhere in it is the signature of the failure this module was rebuilt to end. `is_fresh` tests that against Snowflake's `COPY` history rather than against `_source_modified_at`, which is the S3 object's own last-modified time and so goes stale on a restatement of an old report date.

Re-run the cadence observation with:

```sql
SELECT
    date(_source_modified_at) AS drop_date,
    dayname(_source_modified_at) AS drop_day,
    count(*) AS rows_delivered,
    count(DISTINCT source_filename) AS files,
    max(report_date) AS newest_report_date,
    datediff('day', max(report_date), date(_source_modified_at)) AS lag_days
FROM data_lake.frontrow.eu_media
WHERE _source_modified_at >= dateadd('day', -28, sysdate())
GROUP BY 1, 2
ORDER BY 1 DESC;
```

Drop the `report_date` columns for `eu_asin_sku` / `na_asin_sku`, which carry no date.

---

## Architecture

One asset per feed behind a single `frontrow_setup` asset which creates the schema and the shared Parquet file format all ten feeds need.

```mermaid
flowchart LR
    subgraph Setup
        schema["frontrow_setup - FRONTROW schema plus parquet_format"]
    end

    subgraph EU["EU zone - shark_ninja"]
        eu_media["eu_media"]
        eu_sales["eu_sales"]
        eu_currency["eu_currency_rates"]
        eu_dsp["eu_dsp_asin_perf"]
        eu_products["eu_asin_sku"]
    end

    subgraph NA["NA zone - shark_ninja_na"]
        na_media["na_media"]
        na_sales["na_sales"]
        na_currency["na_currency_rates"]
        na_dsp["na_dsp_asin_perf"]
        na_products["na_asin_sku"]
    end

    schema --> eu_media
    schema --> eu_sales
    schema --> eu_currency
    schema --> eu_dsp
    schema --> eu_products
    schema --> na_media
    schema --> na_sales
    schema --> na_currency
    schema --> na_dsp
    schema --> na_products
```

- The `build_ingest_asset` factory makes all ten ingest assets. Each runs the same sequence against its own prefix, key and tables.
- Each asset also runs the schema and file format DDL again. `deps` does not add the upstream asset to a single-feed run.

```mermaid
flowchart TD
    vendor["FrontRow nightly export"]
    s3["S3 prefix - one Parquet file per report date"]
    stage["External stage s3_frontrow_FEED_stage - CREATE OR REPLACE each run"]
    landing["Transient landing table FEED_landing"]
    check["source_key_is_unique check - counts rows, distinct keys, NULL keys, this run's rows"]
    target["Target table FRONTROW.FEED"]
    cleanup["Landing emptied - DELETE by _run_id plus any batch older than 7 days"]
    fresh["is_fresh check - files copied this run, else days since the last COPY from copy_history"]

    vendor -->|"restates a date by overwriting its file in place"| s3
    s3 --> stage
    stage -->|"COPY INTO without FORCE - new and restated files only"| landing
    landing -->|"prune_superseded_landing - one file version per scope"| landing
    landing --> check
    landing -->|"eight dated feeds: MERGE on the business key, QUALIFY dedupes to one row per key"| target
    landing -->|"then DELETE target rows of the reloaded dates the batch no longer carries"| target
    landing -->|"two asin_sku feeds: INSERT OVERWRITE from the newest snapshot landed"| target
    landing --> cleanup
    target --> fresh
```

Per-feed sequence inside one asset:

1. Create the schema and Parquet file format, then the target table and its transient landing table (all `IF NOT EXISTS`).
2. `CREATE OR REPLACE STAGE` over the feed's exact S3 prefix, then `COPY INTO` the landing table. `metadata$file_last_modified` becomes `_source_modified_at`, `metadata$filename` becomes `source_filename`, and a `current_timestamp()` `_loaded_at` and the run id are stamped on every row.
3. `prune_superseded_landing.sql` deletes older file versions the landing table also holds. See Mixed versions below.
4. Count the landed batch for the `source_key_is_unique` check. The count runs after the prune and before the load.
5. Reject the batch when it holds a NULL key, or a duplicate key on a `strict_key` feed. The run stops before any write.
6. Load the batch into the target, the way the feed requires.
    - The eight dated feeds `MERGE` on the business key.
    - `WHEN MATCHED` needs `src._source_modified_at > tgt._source_modified_at`, so only a newer file overwrites a stored row.
    - Snowflake has no `WHEN NOT MATCHED BY SOURCE` arm, so the MERGE cannot delete.
    - `delete_absent_rows.sql` runs next. It removes what the restatement dropped.
    - FrontRow does drop rows. Two versions of the NA media file for `2026-10-20` hold 3,925 and 4,096 rows.
    - 9 keys in the older file, worth EUR 257.94, are not in the newer one.
    - Those rows would stay forever and would inflate every `SUM` over that date.
    - Two conditions limit the delete, and it reaches only their intersection.

    | Condition | Effect |
    |-----------|--------|
    | The `report_date` is one the batch holds | A date the batch omits is untouched |
    | The batch version is newer than the row | A row this batch delivered is untouched |

    - A batch left by a failed run is older than the target, so it deletes nothing.
    - Measured in `DATA_LAKE_TEST`: 10 superseded rows removed, 23,563 live rows of that date kept, 727,308 rows of other dates kept.
    - An older batch deleted 0 rows.

    #### Mixed versions

    - A run that fails after its COPY leaves its batch. The retry copies a newer version of the same date, so the table holds two versions.
    - Three things then go wrong.

    | Step | Wrong result |
    |------|--------------|
    | `count_landing_keys` | Reports a false duplicate for every shared key |
    | `MERGE` | Can put back a key that the newer file removed |
    | `delete_absent_rows` | Finds that key in the batch and keeps it |

    - `prune_superseded_landing.sql` runs first and deletes the older rows, so the three steps need no version logic.
    - It runs for every feed, and the scope it keeps one version within differs.

    | Feed | Scope |
    |------|-------|
    | The eight dated feeds | One source file |
    | The two `asin_sku` feeds | The whole table |

    The scope is the file, never the report date. One file holds one date, so
    the file is the finer of the two, and it is never NULL.

    The vendor restates a date in place, so the two scopes select the same
    rows and the prune removes the older version before the MERGE reads it.

    Measured in production on 2026-11-06: the six dated targets hold 2,839
    report dates and 2,839 distinct `source_filename` values, one for one.

    Scoping on the date loses a file whose date parsed to NULL: any newer file
    for another date would supersede it.

    The gate would then see no NULL key, the run would load short, and COPY
    history would stop the retry from offering the discarded file again.
    - The scope must still clear a rejected batch, which stays by design.

    A redelivery reuses the file name with a newer version, so the file
    scope removes it.

    Without that, a rejected batch would reject every later delivery, and the
    7-day retention cannot help because the rows are fresh: a permanent stall.
    - Measured in `DATA_LAKE_TEST` with 20 shared keys and 5 removed keys stranded: the count reported 20 duplicates before the prune and 0 after it.
    - The prune deleted 25 rows. The delete then removed the 5 stale target rows. The next run changed nothing.

    The two `asin_sku` feeds `INSERT OVERWRITE` instead, because the vendor delivers them as a complete restatement of every row rather than as a dated increment - so the table should be the snapshot they last sent, not the union of every snapshot ever sent, and an ASIN they drop has to drop here too. `INSERT OVERWRITE` truncates and repopulates in one statement, where `DELETE` followed by `INSERT` would autocommit between the two and leave the target empty if the run died in the window.

    The overwrite is scoped to the newest `_source_modified_at` in the landing table, and `snapshot_versions.sql` decides whether it runs at all: only when that version is strictly newer than the one the target already holds. Sourcing an empty landing table would empty the target, which is the one way this loader can destroy data, and `COPY INTO` skips a snapshot it has already loaded - so on any day the vendor does not rewrite the file, there is nothing to do.

    Comparing versions rather than run ids handles two cases a run-scoped overwrite gets wrong. A run which dies between its `COPY` and its load strands its batch, and those files are marked loaded so they are never offered again; scoping to the run would ignore that batch until the 7-day prune deleted it, leaving an initial load empty indefinitely. And where two materializations overlap, the one which finishes second would otherwise replace a newer snapshot with its own older copy. The version comparison recovers the first and declines the second.
7. `DELETE` this run's rows from the landing table by `_run_id`, and prune anything older than 7 days by `_loaded_at`. Never `TRUNCATE` - that discards Snowflake's per-table COPY load metadata and would make the next run re-ingest the feed's whole history.

Both loaders dedupe with the same `QUALIFY row_number()`, and in the MERGE it is load-bearing rather than cosmetic: MERGE raises "duplicate row detected during DML action" when the source yields more than one row per key, and the NA sales export does exactly that (450 duplicate rows across 137 of its 192 files). Ordering is `_source_modified_at DESC`, then for the sales feeds a tiebreak preferring the more-populated row across all eight metrics, and always `hash(raw_data)` last so the surviving row is deterministic when rows tie on everything else.

### Concurrency

Each ingest asset takes a pool named `frontrow_<feed>`. A deployment limit of 1 on that pool is what serializes two runs of one feed.

**An operator must set that limit.** Until then the pool enforces nothing.

- Two runs of one feed do overlap in practice: a manual materialization during the 05:30 schedule, or a retry started while the first run still works.
- The landing table is shared state from the COPY to the clear. Run B can replace the batch between run A's count and run A's load.

| Guard | What it covers |
|-------|----------------|
| Pool limit of 1 | Every interleaving. Needs the deployment setting |
| `_run_id` on `clear_landing` | A run clears only the rows it copied |
| `HAVING` in `delete_absent_rows.sql` | A NULL-key batch deletes nothing, whoever copied it |
| `_source_modified_at` in the snapshot loader | An older run cannot replace a newer snapshot |

- The SQL guard matters most, because the loss it prevents is silent.
- Measured in `DATA_LAKE_TEST` with a 100-row NULL-key batch: 24,650 rows of that date deleted without the `HAVING`, 0 rows with it.
- Two runs of one feed can still interleave until an operator sets the pool limit.
- Run B can replace run A's batch with one that duplicates a key on a `strict_key` feed. The MERGE then drops a row, unseen.
- `test_every_feed_takes_a_pool_of_its_own` and `test_no_two_feeds_share_a_pool` pin the pool names.

### Asset Checks

- Two checks per ingest asset, twenty in total.
- `source_key_is_unique` never blocks. It warns.
- A failed result means one thing: a duplicate key on a feed which is not `strict_key`. NA sales does this every night.
- `_reject_unloadable_batch` raises on the other conditions, before the result reaches Dagster.
- The MERGE `QUALIFY` keeps one row for each key and reports nothing when it drops the rest.
- The DSP grain has no duplicate in 1,587,027 rows over both zones. A first duplicate is a silent loss, so it must stop the run.
- NA sales duplicates its key every night: 450 rows across 137 of its 192 files. A block there would fail the job every night.
- A NULL key stops the run before any write, on every feed. A duplicate key stops a strict feed the same way.
- `_reject_unloadable_batch` raises, so the landing rows stay for an operator to read.
- A rejected batch stays on the landing table, so the prune is what lets the next delivery clear it.
- Measured in `DATA_LAKE_TEST`: a 40-row NULL-key batch kept rejecting a corrected 60-row delivery until the prune removed it. Both feed shapes.
- The eight targets that predate this rule hold 0 NULL business keys over 5.75M rows, measured in production on 2026-11-06.

#### Unblocking a rejected feed

- A rejected batch stops every later date of that feed, not only the bad one. The prune clears it when the vendor resends the same file.
- The vendor stops resending a file about 30 days after its date, so a rejection on an older file does not clear itself. An operator must act.

| Step | Action |
|------|--------|
| 1 | Read the rejected rows. `SELECT * FROM <feed>_landing WHERE <key> IS NULL` |
| 2 | Decide whether the vendor renamed a field, or sent one bad file |
| 3 | A renamed field needs a `KeyColumn.source` change. See Adding a key column |
| 4 | Repair the landed keys from `raw_data`, which holds the whole row. `UPDATE <feed>_landing SET <key> = <new source> WHERE <key> IS NULL` |
| 5 | Confirm the repair. `SELECT count_if(<key> IS NULL) FROM <feed>_landing` must return 0 |
| 6 | One bad file instead: delete its rows. `DELETE FROM <feed>_landing WHERE source_filename = '<name>'` |
| 7 | Re-run the asset |

- Step 3 alone does not clear the batch. `COPY` has marked the file loaded and will not offer it again.
- The landed rows keep their NULL keys until step 4 repairs them.
- Step 6 drops data the vendor sent. Take it only when step 2 says the file itself is wrong, and record which file.

| Check | Severity | Blocking | Fails when |
|-------|----------|----------|------------|
| `is_fresh` | ERROR | Yes | This run copied no files, and the landing table's `COPY` history shows no load in more than 3 days, or none in the 13-day lookback. |
| `source_key_is_unique` | WARN, on every feed | No | The batch holds a duplicate key on a feed which is not `strict_key`. |

A NULL key, or a duplicate on a `strict_key` feed, raises before this result is emitted.

A NULL key is counted, not skipped, so a duplicated NULL key is visible rather than silently collapsed.

`is_fresh` is deliberately blocking and measured against `information_schema.copy_history` rather than against rows in the target. `report_date` says nothing for the undated products feeds and is confounded by the vendor's ~30 day delivery lag on the dated ones, and the target's own timestamps move only when data changes; an empty delivery, or a retry whose files the first attempt already marked loaded, both leave the target untouched on a perfectly healthy feed. The `COPY` event is recorded either way. A dead prefix fails the run instead of leaving a failed check next to a successful materialization, which is the shape of the silent failure the previous implementation ran with for six weeks.

- Files copied in this run make the check pass. They are the stronger evidence.
- `copy_history` reports nothing for a landing table that an operator dropped and made again. That drop resets the COPY history.
- The check blocks, so `copy_history` alone would fail a run which loaded files seconds before.
- The lookback is 13 days, not the full 14-day `information_schema` retention.
- `start_time` comes from the session clock, so a request for the boundary raises. That error would stop all ten assets.
- `source_key_is_unique` counts the whole landing table, not only the rows of this run. The MERGE reads every row of it.
- `prune_superseded_landing.sql` runs first, so the count sees one file version for each scope. A rerun of the same date is not a duplicate.
- `rows_copied_this_run` is metadata only. The snapshot loader guards on `_source_modified_at`.

---

## Snowflake Tables

All objects live in the `FRONTROW` schema of `DATA_LAKE`.

| Object | Purpose | Load mode |
|--------|---------|-----------|
| `FRONTROW.eu_media`, `FRONTROW.na_media` | Media performance raw store | MERGE on `report_date, asin_marketplace, campaign_type` |
| `FRONTROW.eu_sales`, `FRONTROW.na_sales` | Sales raw store | MERGE on `report_date, asin_marketplace` |
| `FRONTROW.eu_currency_rates`, `FRONTROW.na_currency_rates` | Exchange rate raw store | MERGE on `report_date, currency_pair` |
| `FRONTROW.eu_dsp_asin_perf`, `FRONTROW.na_dsp_asin_perf` | Amazon DSP per-ASIN raw store | MERGE on `report_date, order_id, line_item_id, asin, conversion_type` |
| `FRONTROW.eu_asin_sku`, `FRONTROW.na_asin_sku` | Product dimension raw store | `INSERT OVERWRITE` from the newest snapshot in the landing table, deduped on `asin_marketplace` |
| `FRONTROW.<feed>_landing` (10) | Scratch space holding one batch mid-run | `COPY INTO`, then emptied by the same run |
| `FRONTROW.parquet_format` | Shared Parquet file format | `CREATE FILE FORMAT IF NOT EXISTS` |
| `FRONTROW.s3_frontrow_<feed>_stage` (10) | External stage over the feed's exact S3 prefix | `CREATE OR REPLACE` on every run |

Schema details:

- Target tables are permanent and hold the key columns, `raw_data VARIANT`, `source_filename VARCHAR`, `_source_modified_at TIMESTAMP_NTZ NOT NULL` and `_loaded_at TIMESTAMP_TZ NOT NULL`.
- Landing tables are `TRANSIENT` (they sit at zero rows between runs, so Fail-safe storage on them would only bill for rows the same run deletes minutes later) and add `_run_id VARCHAR`.
- `_loaded_at` is `TIMESTAMP_TZ NOT NULL` from `current_timestamp()`, the tracking column AGENTS.md requires on every table: when this pipeline wrote the row.
- `_source_modified_at` is the S3 object's own last-modified time and is what decides which version of a restated file a row came from. It is `TIMESTAMP_NTZ` because that is exactly what `metadata$file_last_modified` returns - a naive value already in UTC. A `TIMESTAMP_TZ` column would make Snowflake attach the session offset to it, so the stored time would depend on where the job ran.
- The landing prune measures `_loaded_at`, never `_source_modified_at`: a file the vendor wrote a year ago and this pipeline copied seconds ago carries a year-old `_source_modified_at`, so pruning on that could delete rows another run had copied but not yet merged - and because COPY had already recorded those files as loaded, they would never be copied again.
- Both DDL scripts are one `CREATE TABLE IF NOT EXISTS` and carry no `ALTER`. `test_table_ddl_is_a_single_create_with_no_reconciliation` pins that.
- A new key column therefore does not reach a table that exists. See Adding a key column below.
- `_source_modified_at` is `NOT NULL` on every row, because the DDL never migrates a table.
- The MERGE guard is the bare `src._source_modified_at > tgt._source_modified_at`, with no NULL arm. `delete_absent_rows.sql` needs the same.

### Adding a key column

- The DDL does not add a column to a table that exists. An operator must migrate the table by hand.
- Do not drop the target table alone. The landing table keeps the COPY history, so the next run skips every unchanged file.

**Backfill the new column before any file replays with the expanded key.** An empty column breaks the load in two ways at once.

| Statement | Result on a NULL key column |
|-----------|-----------------------------|
| `MERGE` | `equal_null` does not match the stored row, so it inserts a second row |
| `delete_absent_rows.sql` | A replayed file carries the same `_source_modified_at`, so the version guard keeps the original |

The table doubles. Steps 3 and 4 below are what prevent that.

1. Stop the schedule.
2. `ALTER TABLE <target> ADD COLUMN <name> <type>`. Every stored row now holds NULL there.
3. Backfill: `UPDATE <target> SET <name> = <expression>`. Use the same `raw_data` path the `COPY INTO` reads, without the `$1:` prefix.
4. Validate: `SELECT count(*) FROM <target> WHERE <name> IS NULL` must return 0. Stop here if it does not.
5. Deploy the code that adds the column to `Feed.key`.
6. `DROP TABLE <feed>_landing`. This resets the COPY history.
7. Run the job. Every file in the bucket loads again.
8. Start the schedule.
- Step 3 can only fill a column whose value is in `raw_data`.
- A key column that reads a Parquet field the stored rows never held has no backfill. Rebuild the target instead.
- Step 7 only reloads the files that are still in the bucket.
- For `dsp_asin_perf` the vendor keeps 30 days. Older report dates cannot be refilled, so the backfill in step 3 is the only source for them.

### Legacy objects

`FRONTROW.frontrow_ingestion` (the pre-rebuild target) and `FRONTROW.S3_FRONTROW_SCHEMA_STAGE` (which points at `frontrow/shark_ninja/schema-test/F_MEDIA_PERF.View`, a prefix the vendor abandoned on 2026-06-19) are left over from the implementation removed in #747. No code writes to either, nothing in this module drops them, and the stage still holds live AWS credentials for a dead path. They need dropping by hand:

```sql
DROP TABLE IF EXISTS data_lake.frontrow.frontrow_ingestion;
DROP STAGE IF EXISTS data_lake.frontrow.s3_frontrow_schema_stage;
```

`FRONTROW.parquet_format` is shared with the current pipeline and identical to what it creates, so it needs no action.

### Rows stranded before this change

- `delete_absent_rows.sql` only reaches a date the vendor sends again, so it does not clean what the old MERGE already stranded.
- Measured in production on 2026-11-06, over both media targets:

| Target | Rows | Stranded | Dates hit | Stranded cost | Inflation |
|--------|------|----------|-----------|---------------|-----------|
| `NA_MEDIA` | 928,936 | 1,729 | 106 / 265 | EUR 167,954.08 | 0.444 % |
| `EU_MEDIA` | 3,068,115 | 2,371 | 109 / 674 | EUR 84,593.17 | 0.183 % |

- A stranded row is one whose `_source_modified_at` is behind the newest for its date. Checked against S3 on one date per zone, exact both times.
- Dates inside the vendor's 30-day window clean themselves on the next delivery. The rest need a one-off delete, which this PR does not do.

| Job | Schedule | Cron | Timezone | Notes |
|-----|----------|------|----------|-------|
| `frontrow_ingest` | 05:30 daily (09:30 UTC under EDT, 10:30 UTC under EST) | `30 5 * * *` | `America/New_York` | Schedule `frontrow_daily_schedule`. Materializes `frontrow_setup` plus all ten ingest assets. |

FrontRow exports both zones overnight - EU lands around 01:00 and NA around 05:00 America/New_York - so 05:30 clears the later of the two by about half an hour. The timezone anchor keeps that offset stable across the EST/EDT shift. The schedule's default status follows the deployment convention in `sharkninja.common.env_id`.

The job is safe to re-run: `COPY INTO` skips files it has already loaded, and the MERGE is an upsert on a stable key, so a second run of the same job changes zero rows.

- The `dsp_asin_perf` feeds reload their whole 30-day window every night. That is the heaviest work in this job.
- Measured in `DATA_LAKE_TEST` on an XS warehouse, with the landing tables dropped first: 42.0s wall clock for both zones.
- These are the statement times for the NA feed: 30 files, 836,156 rows, into a target that already holds the same.

| Statement | Seconds |
|-----------|---------|
| `COPY INTO` | 9.2 |
| `prune_superseded_landing` | 0.8 |
| `count_landing_keys` | 0.3 |
| `MERGE` | 5.1 |
| `delete_absent_rows` | 0.8 |
| `clear_landing` | 0.6 |

- Nothing here needs faster SQL. The numbers are here so that a later change shows a regression.
- One statement is sensitive to how it is written.
- `delete_absent_rows.sql` took 134.0s against the EU feed when its anti-join drove the plan.
- `equal_null()` cannot be a hash-join key, so the anti-join read every target row.
- The script now groups the landed version to one row for each reloaded date.
- The date and version guards filter the target first. The statement takes 0.5s to 1.7s.
- Keep that order if you rewrite the script.

---

## Module Structure

```
sharkninja/frontrow/
|-- __init__.py
|-- _constants.py        # Feeds, key columns, S3 prefixes, schema and format names
|-- definitions.py       # Wires the assets, job and daily schedule
|-- frontrow.md
|-- assets/
|   |-- __init__.py
|   |-- frontrow_ingestion.py    # Schema asset, per-feed asset factory, both checks
|-- sql/
|   |-- clear_landing.sql        # DELETE this run's rows plus the 7-day prune
|   |-- copy_into_landing.sql    # COPY INTO without FORCE, stamps key columns and metadata
|   |-- count_landing_keys.sql   # Rows, distinct keys, NULL keys and this run's rows, in one pass
|   |-- create_file_format.sql   # Shared Parquet file format
|   |-- create_landing_table.sql # Transient landing table
|   |-- create_table.sql         # Permanent target table
|   |-- days_since_last_load.sql # Freshness measured on the landing table's COPY history
|   |-- delete_absent_rows.sql   # Removes rows a restatement of a reloaded date dropped
|   |-- merge_into_target.sql    # Deduping upsert on the business key
|   |-- overwrite_target.sql     # Atomic snapshot replace, for the asin_sku feeds
|   |-- prune_superseded_landing.sql # Keeps one file version per scope
|   |-- snapshot_versions.sql    # Landing vs target snapshot version, guarding the overwrite
```

The stage DDL is not one of these. FrontRow's only departure from every other domain is its bucket - the shared SFTP one rather than the one `DAGSTER_AWS_BUCKET` names - so it uses `common.snowflake.BaseClient.create_stage_from_resource`, which takes the bucket as an argument, and `FrontrowSnowflakeClient` carries nothing but the schema name and the path to this directory.
