# Bazaarvoice

Dagster pipeline that loads Bazaarvoice product reviews for four regions into the `BAZAARVOICE_REVIEWS` schema in Snowflake.

---

## Overview

The module has one daily-partitioned asset for each region: EU, US, CA, and MX.

Each region is a separate Bazaarvoice display with its own catalog and table.

The Conversations API has no bulk reviews endpoint. Every run scans the region's catalog.

Then the run pulls reviews for each changed product.

A run can also check each product page against Snowflake. It flags rows that the page no longer shows with `removed_at`. The run never deletes rows.

### Data Sources

| Pipeline | API Platform | Endpoint | Description |
|----------|-------------|----------|-------------|
| Catalog scan | Bazaarvoice Conversations API v5.4 (`api.bazaarvoice.com`) | [`/data/products.json`](https://developers.bazaarvoice.com/v1.0-ConversationsAPI/reference/get_data-products-json) | Product ids, review totals, and products with changed reviews |
| Reviews | Bazaarvoice Conversations API v5.4 (`api.bazaarvoice.com`) | [`/data/reviews.json`](https://developers.bazaarvoice.com/v1.0-ConversationsAPI/reference/get_data-reviews-json) | Reviews of one product, filtered by `ProductId` |

### Before using the data

- A row with `removed_at IS NULL` is a review that the page shows. Downstream queries must filter on this condition.
- A row with a `removed_at` timestamp is a review that the page stopped showing. Bazaarvoice deleted the review or moved it to another product.
- A later fetch of the same review clears `removed_at`.

---

## Architecture

The module is a fan-out. One chain repeats for each region, so the diagram shows one representative chain.

```mermaid
flowchart LR
    subgraph Extract
        SCAN["catalog scan<br/>products.json with Stats and FilteredStats"]
        INC["incremental pull<br/>changed products only"]
    end
    subgraph Land
        S3A["S3 incremental/ prefix"]
    end
    subgraph Load
        LAND["COPY into landing table<br/>scoped by run_id"]
        MRG["MERGE on review_id,<br/>product_id, reference_sku"]
    end
    subgraph Reconcile["Reconcile (check and full modes)"]
        CNT["page counts from Snowflake<br/>removed_at IS NULL"]
        SEL["select pages<br/>count differs from API"]
        FULL["complete pull per page<br/>plus one marker row"]
        S3B["S3 reconcile/ prefix"]
        STG["stage missing rows<br/>session TEMPORARY table"]
        CNF["ask the API for each staged id<br/>keep the rows it still shows"]
        CAP{"staged count<br/>within cap?"}
        FLG["UPDATE removed_at"]
        FAIL["fail the run<br/>no API call, no flag"]
    end

    SCAN --> INC --> S3A --> LAND --> MRG
    MRG --> CNT --> SEL --> FULL --> S3B --> LAND
    MRG --> STG --> CAP
    CAP -- yes --> CNF --> FLG
    CAP -- no --> FAIL
    FLG --> SF[("Snowflake<br/>BAZAARVOICE_REVIEWS.REVIEWS_region")]
```

The reconcile phase reuses the landing table, COPY check, and MERGE of the incremental phase.

The second pass through `LAND` and `MRG` carries the reconcile files.

```mermaid
flowchart LR
    UNIT["1 asset chain<br/>scan -> pull -> S3 -> COPY -> MERGE -> flag"]
    UNIT --> N["x 4 regions<br/>(EU, US, CA, MX)"]
    N --> SF[("Shared schema BAZAARVOICE_REVIEWS<br/>one table per region")]
```

### Data flow

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant API as Bazaarvoice API
    participant S3 as S3 (bazaarvoice/reviews_region)
    participant SF as Snowflake (BAZAARVOICE_REVIEWS)

    DG->>API: scan catalog (rate-limited)
    API-->>DG: review totals and changed products
    DG->>API: pull reviews of changed products
    DG->>S3: write files under span/run_id/incremental/
    DG->>SF: COPY into landing table, check row count
    DG->>SF: MERGE into target table
    DG->>SF: clear landing rows
    DG->>S3: delete the run prefix
    opt check or full mode
        DG->>SF: count rows per page
        DG->>API: pull every review of selected pages
        DG->>S3: write files under span/run_id/reconcile/
        DG->>SF: COPY, check count, MERGE
        DG->>SF: stage missing rows, then check the cap
        DG->>API: ask each page for its staged review ids
        DG->>SF: unstage the rows the API still shows, then UPDATE removed_at
    end
```

### Run modes

`ReviewsConfig` sets the mode and the flag cap for a run.

| Mode | Behavior |
|------|----------|
| `incremental` | Default for manual runs and backfills. Loads changed reviews only. |
| `check` | Incremental load, then a full pull of each page whose Snowflake count differs from the API total. |
| `full` | Incremental load, then a full pull of every page that has reviews or rows. |

- `max_flagged_rows` is the most rows that a run may flag.
- The default is 5% of the region's rows that have `removed_at IS NULL`, and never less than 100 rows.
- A `max_flagged_rows` of `0` flags no row. When the run finds rows to flag, it fails and reports their count.
- A dry run that finds no row to flag succeeds.
- The cap check comes before the API lookup. So the real run can flag fewer rows than the dry run reported.
- A check with no page to pull skips the pull, the load, and the flag step.

### Reconcile details

- The check also selects products that Snowflake holds but the catalog no longer lists. It does this only when the catalog scan was stable.
- A complete pull uses no date filter and sorts on `Id:asc`.
- A page passes when every request returns the same `TotalResults`. Each review must appear once.
- The run retries a page that changed during the pull once. Then it skips the page with a warning and flags no row on that page.
- An API error that outlasts the retries fails the run. The run does not skip that page.
- The run stages only rows that loaded before the pull began, by the Snowflake clock. The run does not judge rows from a concurrent run.
- If the staged count is above the cap, the run fails and flags nothing.
- Before the flag, the run asks the API for the staged review ids, 100 per request, with the page filter of the pull.
- The run removes each row that the API still shows from the list. The match uses the full key, so a stale copy stays on the list.
- The run asks only about rows whose SKU matches the catalog spelling. A row under another case of the SKU is a stale copy.
- A product absent from the catalog has no catalog spelling. So the run asks about every row of its page.
- When an API answer is incomplete, the run keeps every row of that request. A doubt never flags a review.
- If the DELETE removes fewer rows than the API still shows, the run fails before the flag.
- A check that skips more than half of its pages, and at least 10, fails after the flag. The failure raises the alert.
- A page that changes between two requests of a pull can hide a review. This lookup stops the run from flagging it.
- The flag also needs the `_loaded_at` that the list saw. The run skips a row that another run merged after the list.

---

## Snowflake Tables

All tables live in the `BAZAARVOICE_REVIEWS` schema. `<R>` is the region code: `EU`, `US`, `CA`, or `MX`.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `REVIEWS_<R>` | One row per review, product, and reference SKU | MERGE on (`review_id`, `product_id`, `reference_sku`) |
| `REVIEWS_<R>_LANDING` | Transient copy of the run's JSON files | COPY, then delete by `_run_id` |
| `REVIEWS_<R>_STAGE` | External stage over the region's S3 prefix | Each run creates it |
| `REVIEWS_<R>_REMOVED` | Session TEMPORARY table of rows to flag | The check phase creates it |

Columns of `REVIEWS_<R>`:

- `review_id`, `product_id`, and `reference_sku` form the grain and are NOT NULL.
- `content_locale`, `is_syndicated`, and `last_modification_time` come from the review.
- `review` holds the full JSON payload as a VARIANT.
- `_loaded_at` is the audit timestamp. An insert or a MERGE update sets it. The flag keeps it, so dbt never prefers a flagged copy.
- `removed_at` is a TIMESTAMP_TZ. Each run adds it with `ADD COLUMN IF NOT EXISTS` when it is absent.

Load rules:

- A MERGE update applies only when the new `last_modification_time` is later than the stored value. A stale rerun cannot replace a newer review.
- A MERGE of a row with a `removed_at` timestamp clears the flag.
- Each run deletes its own landing rows by `_run_id`. It also deletes rows older than 7 days that a crashed run left.

---

## Jobs and Schedules

Each region has one job and one schedule. The job name is `bazaarvoice_reviews_<r>`, and the schedule name is `bazaarvoice_reviews_<r>_schedule`.

| Region | Job | Asset | Stagger |
|--------|-----|-------|---------|
| EU | `bazaarvoice_reviews_eu` | `bazaarvoice_load_reviews_eu_to_snowflake` | +0 min |
| US | `bazaarvoice_reviews_us` | `bazaarvoice_load_reviews_us_to_snowflake` | +10 min |
| CA | `bazaarvoice_reviews_ca` | `bazaarvoice_load_reviews_ca_to_snowflake` | +20 min |
| MX | `bazaarvoice_reviews_mx` | `bazaarvoice_load_reviews_mx_to_snowflake` | +30 min |

Each schedule ticks six times a day. The stagger starts the four catalog scans at different times.

| Tick (UTC, EU) | Partition loaded | Mode |
|----------------|------------------|------|
| 00:20 | Yesterday | `check` |
| 05:00 | Yesterday | `check`, or `full` on Sunday |
| 11:20, 14:20, 17:20, 20:20 | Today | `check` |

- EU ticks at :20, not :15. BV publishes review changes at about :15 to :18, and a check at :15 read pages mid-change.
- The other regions add their stagger to :15, or to :00 at 05. US ticks at 00:25 and 05:10, CA at 00:35 and 05:20, MX at 00:45 and 05:30.
- The run key is the partition plus the tick time. Each tick has a unique key.
- The schedule skips a tick while a run of the same job is in progress.
- Scheduled runs carry the tag `dagster/max_runtime` set to 6 hours.
- Scheduled runs tag the mode as `bazaarvoice/mode`.

### Runs per Week

On Sunday, the 05:00 tick runs `full` in place of `check`. So each region runs 6 times a day, every day.

| Day | Runs per region | Runs for 4 regions |
|-----|-----------------|--------------------|
| Monday to Saturday | 6 `check` a day | 6 days × 6 × 4 = 144 |
| Sunday | 5 `check` + 1 `full` | 6 × 4 = 24 |
| Week | 42 | 168 |

### Partitions and Backfill

- Each asset uses `DailyPartitionsDefinition` from `2019-01-01` in UTC.
- `end_offset=1` adds today's key, which the four daytime ticks load.
- The API filter uses epoch seconds, so UTC days tile without gaps.
- `BackfillPolicy.single_run` runs a whole backfill range as one run. The range costs one catalog scan.

```mermaid
flowchart LR
    subgraph daily["DailyPartitionsDefinition (UTC, from 2019-01-01)"]
        KEY["partition key = one UTC day"]
    end
    KEY --> WIN["LastModificationTime window<br/>epoch seconds, day start to day end"]
    WIN --> SCAN["one catalog scan"]
    SCAN --> SF[("REVIEWS_region")]
```

```mermaid
sequenceDiagram
    actor U as User
    participant DG as Dagster backfill
    participant API as Bazaarvoice API
    participant SF as Snowflake

    U->>DG: backfill start .. end
    Note over DG: single_run policy, one run for the range
    DG->>API: catalog scan for the whole window
    DG->>API: pull changed products
    DG->>SF: COPY, verify, MERGE
    DG-->>U: one run, span named start_end
```

---

## When the run fails

| Failure | Meaning | Action |
|---------|---------|--------|
| `COPY loaded N of M rows` | Snowflake loaded fewer rows than the run wrote | Check the S3 prefix and the landing table. Rerun the partition. |
| Rows flagged above the cap | The run staged more rows than the cap. It flagged nothing. | Check the API. Rerun with a larger `max_flagged_rows`. |
| `Skipped N of M pages` | Most page lists were incomplete or changed during the pull. The other pages loaded. | Check the API. A `check` pulls a skipped page again only if its count still differs. Rerun with `mode: full` to pull all of them. |
| `Scanned only N of M products` | The catalog scan ended short | Rerun the partition. The scan misses every product after the gap. |
| API failed after 5 attempts | The API kept returning errors or rate limits | Wait, then rerun. Merges are idempotent. |

---

## Module Structure

```
sharkninja/bazaarvoice/
|-- __init__.py
|-- _api.py              # Conversations API client: catalog scan, review pulls, retries, pacing
|-- _constants.py        # Regions, endpoints, limits, schedule times
|-- _reconcile.py        # Choice of pages to check, and the default flag cap
|-- _snowflake.py        # Snowflake client: COPY, MERGE, page counts, flag
|-- bazaarvoice.md
|-- definitions.py       # Jobs and the six-tick schedule for each region
|-- assets/
|   |-- __init__.py
|   |-- reviews.py       # Region asset factory, run config, run flow
|-- partitions/
|   |-- __init__.py      # Daily partition definition
|-- sql/
|   |-- add_removed_at_column.sql
|   |-- clear_landing.sql
|   |-- copy_into_landing.sql
|   |-- create_table.sql
|   |-- flag_removed_reviews.sql
|   |-- merge_into_table.sql
|   |-- select_current_time.sql
|   |-- select_page_review_counts.sql
|   |-- select_staged_removals.sql
|   |-- stage_removed_reviews.sql
|   |-- unstage_removals.sql
```

---

## API Details

### Authentication

Each region has its own passkey. The client sends it as the `passkey` query parameter with `apiversion` 5.4.

The logs and errors never print the request URL, so the passkey stays out of them.

An HTTP error names the endpoint only. A failed connection drops its cause.

### Pagination

- Page size is 100. The API rejects an `Offset` above 300000, so the walk stops there.
- Both walks sort on a unique key: `Id:asc` for the catalog and complete pulls, `LastModificationTime:asc,Id:asc` for incremental pulls.
- An empty page before the reported total raises an error. The run never treats it as the end of the data.
- The `LastModificationTime` filter takes epoch seconds. Milliseconds match nothing and raise no error.

### Rate Limiting

- The key allotment is 3000 requests a minute. The live storefronts share the keys.
- The client paces itself to 1200 requests a minute for each passkey.
- The API can return a rate limit as HTTP 200 with an error body or the `X-Bazaarvoice-Error-Detail` header. The client treats both as a rate limit.
- The client makes up to 5 attempts on connection errors, HTTP 429, HTTP 5xx, rate limits, and responses that are not JSON.
- The client honors `Retry-After`, up to 60 seconds. Without it, the wait is 2 to the power of the attempt number, capped at 60 seconds.

### Throughput

- 8 worker threads pull products in batches of 200.
- The run starts a new JSON file after 5000 reviews. A file can hold more, as a product's rows stay together.
- A product's rows stay in one file, so a marker row never loads without the reviews of its page.
