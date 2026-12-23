# Tracksuit

Weekly-checked pipeline that loads each monthly Tracksuit brand tracking wave into the `TRACKSUIT` schema.

---

## Overview

Tracksuit runs a monthly brand survey. Each monthly result is a **wave**, dated the 1st of the month. The data starts with the 2026-04 wave.

The pipeline reads 16 category views. A view is one category in one country, with the SharkNinja brand and its competitors.

- The 4 categories are Shark Beauty, Shark Vacuums & Air Care, Ninja Kitchen, and Ninja Outdoor.
- The 4 countries are US, UK, FR, and DE.

One run loads one wave. The run pulls every figure whose date window ends at that wave.

| Pipeline | API Platform | Endpoint | Description |
|----------|-------------|----------|-------------|
| `tracksuit_category_views` | Tracksuit API v2 | [`GET /category-views`](https://gotracksuit.github.io/public-api-monorepo/openapi.json) | The views that the token can read |
| `tracksuit_category_view_details` | Tracksuit API v2 | [`GET /category-views/{id}`](https://gotracksuit.github.io/public-api-monorepo/openapi.json) | View metadata. Only source of the correct hero brand flag |
| `tracksuit_funnel` | Tracksuit API v2 | [`GET /category-views/{id}/funnel`](https://gotracksuit.github.io/public-api-monorepo/openapi.json) | Funnel figures for each brand and metric |
| `tracksuit_funnel_significance` | Tracksuit API v2 | [`GET /category-views/{id}/funnel/significance`](https://gotracksuit.github.io/public-api-monorepo/openapi.json) | Change of each funnel figure between two waves |
| `tracksuit_conversion_significance` | Tracksuit API v2 | [`GET /category-views/{id}/conversion/significance`](https://gotracksuit.github.io/public-api-monorepo/openapi.json) | Change of each conversion figure between two waves |
| `tracksuit_statements` | Tracksuit API v2 | [`GET /category-views/{id}/statements`](https://gotracksuit.github.io/public-api-monorepo/openapi.json) | Brand statements that respondents choose |
| `tracksuit_profile` | Tracksuit API v2 | [`GET /category-views/{id}/profile`](https://gotracksuit.github.io/public-api-monorepo/openapi.json) | Respondent profile of each brand by dimension |

The base URL is `https://api.gotracksuit.com/v2`. The vendor reference is the [OpenAPI spec](https://gotracksuit.github.io/public-api-monorepo/openapi.json), version 2.3.0.

The [help centre](https://help.gotracksuit.com/en/collections/19803429-using-tracksuit-s-api) has the guides. The help guide on authentication is wrong (see API Details).

The module does not load two endpoints: `/conversion` and `/media-consumption`.

`/conversion/significance` does not need `/conversion`. A live check on 2026-11-23 confirmed this for all 16 views.

### What one partition pulls

For wave W, each asset makes these calls for every view.

| Asset | Calls for wave W |
|-------|------------------|
| `tracksuit_funnel` | The funnel at W for smoothings 1mo to 12mo, with `minimum_indicator=INSUFFICIENT` |
| `tracksuit_funnel_significance` | W against each earlier wave (up to 12 waves apart), at 1mo and 3mo |
| `tracksuit_conversion_significance` | The same pairs as funnel significance, at 1mo and 3mo |
| `tracksuit_statements` | Each pooled window that ends at W (1 to 12 waves), for 6 gates |
| `tracksuit_statements` (SUBC) | The latest 6 and latest 3 waves for each SUBC value, for 6 gates |
| `tracksuit_profile` | Each window that ends at W, for 6 funnel metrics |

- Tracksuit compares only the first and last wave of a window, so each pair is one call.
- The 6 gates come from the `statement_funnel_metrics` field of the view metadata.
- The module never selects statements by text. A statement match is exact and case-sensitive.
- The 2026-04 wave needs about 950 calls. Each later wave needs about 250 more, up to about 3,800 at the 12-wave cap.
- Local runs made about 1.3 calls a second. The API response time sets this pace, not the 3-a-second limit.
- A run takes about 12 minutes for 2026-04, about 40 minutes for 2026-10, and about 70 minutes at the cap.
- The first backfill (Apr to Oct 2026) needs about 12,000 calls and takes about 3 hours.

---

## Architecture

```mermaid
flowchart LR
    subgraph Extract_and_Land["Extract and Land"]
        CV["tracksuit_category_views"]
        CVD["tracksuit_category_view_details"]
        FN["tracksuit_funnel"]
        FS["tracksuit_funnel_significance"]
        CS["tracksuit_conversion_significance"]
        ST["tracksuit_statements"]
        PR["tracksuit_profile"]
    end

    CV --> CVD --> FN --> FS --> CS --> ST --> PR
```

Each edge is a `deps` link. A failed asset stops the assets after it. Each data asset reads the view list and metadata itself, so it can run alone.

Each asset lands its files in S3 and loads one table. All assets use the pool `tracksuit_api`.

```mermaid
flowchart LR
    API["Tracksuit API v2<br/>paced 3 req/s, 6 threads"] --> S3["S3 JSON files<br/>one array file per view"]
    S3 --> COPY["ONE COPY per run folder<br/>append, ON_ERROR ABORT_STATEMENT"]
    COPY --> SF[("TRACKSUIT.endpoint table<br/>append-only snapshots")]
    SF --> CHK["Count rows with this _run_id<br/>raise if different"]
```

```mermaid
sequenceDiagram
    participant Asset as Dagster asset
    participant API as Tracksuit API
    participant S3 as S3
    participant SF as Snowflake

    Asset->>API: calls for each view (retry on 429 and 5xx)
    API-->>Asset: items and resolved period
    Asset->>S3: one JSON file per view, in endpoint/wave/run_id/
    Asset->>SF: one COPY of the folder
    SF-->>Asset: rows loaded
    Asset->>SF: count rows for this _run_id
    Note over Asset: raise if count differs from rows written
```

---

## Snowflake Tables

All tables are in schema `TRACKSUIT`. The database comes from the shared Snowflake resource. In prod it is `DATA_LAKE`.

| Table | One row is |
|-------|------------|
| `TRACKSUIT.CATEGORY_VIEWS` | One view from the view list, per run |
| `TRACKSUIT.CATEGORY_VIEW_DETAILS` | One view, with the whole metadata in `item`, per run |
| `TRACKSUIT.FUNNEL` | One brand, metric and smoothing at one wave, per run |
| `TRACKSUIT.FUNNEL_SIGNIFICANCE` | One brand, metric and smoothing for one pair of waves, per run |
| `TRACKSUIT.CONVERSION_SIGNIFICANCE` | One brand, conversion step and smoothing for one pair of waves, per run |
| `TRACKSUIT.STATEMENTS` | One brand, statement and gate for one window and sub-category filter, per run |
| `TRACKSUIT.PROFILE` | One brand, metric and dimension value for one window, per run |

All tables have the same columns.

| Column | Meaning |
|--------|---------|
| `_file_name` | The S3 file that held the row |
| `partition_period` | The wave of the run |
| `category_view_id` | The Tracksuit view |
| `requested_start_period`, `requested_end_period` | The window that the call asked for |
| `resolved_start_period`, `resolved_end_period` | The window that Tracksuit used |
| `smoothing`, `metric`, `filters` | The call parameters. `filters` is NULL for a call with no filter |
| `item` | The whole API item, as `VARIANT` |
| `_retrieved_at` | The start of the asset's API calls. All rows of one asset run share it |
| `_run_id` | The Dagster run that wrote the row |
| `_loaded_at` | The time of the COPY |

Every run appends a snapshot. The pipeline never updates or deletes a row. Downstream models keep the latest row for each key.

Key on `resolved_start_period` and `resolved_end_period`. Tracksuit moves a start before April to April. It moves a far end back to the latest wave.

### Read the latest snapshot

The brand, metric and dimension are in `item`. This query keeps the latest funnel row for each key.

```sql
SELECT *
FROM TRACKSUIT.FUNNEL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY
        category_view_id,
        item:brand:id::VARCHAR,
        item:metric::VARCHAR,
        item:smoothing::VARCHAR,
        item:period_start::DATE
    ORDER BY _retrieved_at DESC
) = 1;
```

### The three dates

| Column | Answers |
|--------|---------|
| `partition_period` | Which wave the run loaded |
| `_retrieved_at` | When the asset started its API calls. Use it to judge freshness |
| `_loaded_at` | When the row reached Snowflake |

### Before using the data

- The API has no respondent counts. Only `sample.indicator` shows quality: RELIABLE, DIRECTIONAL, or INSUFFICIENT.
- The module keeps low-sample rows.
- The hero brand flag is wrong in data rows (they say false). Read it from `CATEGORY_VIEW_DETAILS`.
- `PROFILE` excludes a brand with 0% unprompted awareness. It can have fewer rows than brands times dimension values.
- Profile dimension names depend on the country. Examples are "Region - France" and the US "Census division".
- A category name can carry a suffix, such as "Small Kitchen Appliances - 2".
- A brand name can have trailing spaces.
- The dbt staging models remove the suffix and the spaces.
- The early 3mo figures (April and May) cover fewer months.

---

## Jobs and Schedules

| Name | Type | Schedule (UTC) | Cron | Selection |
|------|------|----------------|------|-----------|
| `tracksuit_ingest` | Job | None | None | All 7 assets. In-process executor, so steps run one at a time |
| `tracksuit_weekly_schedule` | Schedule | Monday 10:00 | `0 10 * * 1` | Requests the missing assets of one wave |

How the schedule works:

- It runs in prod only. A branch deployment has no history, so it would reload every wave on the shared limit.
- The default status comes from the environment id.
- It skips if the job is running.
- It lists the waves in which any asset is not materialized.
- It makes one 1-month funnel call per view over those waves. The `period_start` of the rows shows the released waves.
- The calls run in parallel, with 2 attempts and a 20 second timeout. A local tick took about 12 seconds.
- It requests the oldest missing wave that every view has, with only the missing assets of that wave.
- A wave that at least one view never gets does not stop later waves. The tick logs a warning that names it.
- It requests one partition per tick, so schedule runs never overlap.
- A failed check (for example a 401) fails the tick. The tick does not skip without a reason.
- An empty view list also fails the tick, as it fails the ingest. It points to lost access.
- The funnel asset also fails if a view has no rows for the wave alone.
- By then the run has appended the view list and the view details.
- The release guard stops the funnel rows from loading.

### Partitions and Backfill

The module uses `MonthlyPartitionsDefinition`. It starts at 2026-04-01, uses UTC, and has `end_offset=0`.

```mermaid
flowchart LR
    subgraph monthly["MonthlyPartitionsDefinition (1 key = 1 wave)"]
        P1["2026-04-01"]
        P2["2026-05-01"]
        P3["..."]
        P4["2026-10-01"]
    end
    monthly --> RUN["One run per wave<br/>all 7 assets, pool tracksuit_api"]
    RUN --> TBL[("7 tables<br/>one snapshot per run")]
```

```mermaid
sequenceDiagram
    participant Tick as Weekly schedule
    participant DG as Dagster
    participant API as Tracksuit API
    participant SF as Snowflake

    Tick->>DG: list the waves with a missing asset
    Tick->>API: one funnel call per view over those waves
    alt wave released
        Tick->>DG: RunRequest for the oldest wave that every view has
        DG->>API: load the missing assets
        DG->>SF: append a snapshot
    else not released
        Tick->>DG: skip, retry next Monday
    end
```

```mermaid
sequenceDiagram
    actor U as User
    participant DG as Dagster backfill
    participant API as Tracksuit API
    participant SF as Snowflake

    U->>DG: backfill 2026-04-01 to 2026-10-01
    Note over DG: one run per wave, limit 1 on the pool
    loop each wave W
        DG->>API: all calls for W, paced
        DG->>SF: one COPY per endpoint
    end
    DG-->>U: status of each wave
```

Runbook:

1. After the merge, set the limit of the pool `tracksuit_api` to 1 in prod. This is an ops step.
2. Do not start the backfill from the asset graph. The schedule cannot see that backfill, so it could load a wave again.
3. Do not run the backfill in two environments at once. They share one rate limit.
4. Open the `tracksuit_ingest` job.
5. Launch a backfill of the partitions 2026-04-01 to 2026-10-01. The schedule sees the runs of this job and waits.

Notes on re-runs:

- A re-run of a loaded wave appends another snapshot.
- A failed run can load some endpoints and not others. For example, the funnel loads, and then the statements step fails.
- The funnel rows of that run stay in the table. The statements files stay in S3 and are not loaded.
- A rebuild from S3 must take only the folders whose `_run_id` is in the table of that endpoint.

### When the run fails

| Symptom | Cause | Action |
|---------|-------|--------|
| 401 | The token is expired or not valid | Renew the token |
| 403 | The user lost view access, or the request has a Bearer prefix | Check access and the header |
| 422 or 400 | A request bug | Fix the code |
| Repeated 429 or 5xx | Tracksuit is unavailable, or another run uses the same Tracksuit user | Wait, then check other runs |
| "Has not released wave" | A partial release | Wait for the next schedule tick |
| Row count error after the COPY | The table and the files disagree | Check the S3 folder and the table |

---

## Module Structure

```
sharkninja/tracksuit/
|-- __init__.py
|-- _api.py            # HTTP client: pacing, retries, paging, token expiry
|-- _constants.py      # Endpoints, schema, limits, partitions, schedule
|-- _requests.py       # Builds the calls of each endpoint for a wave
|-- _snowflake.py      # Table, stage and COPY helpers
|-- definitions.py     # Job, weekly schedule, release probe
|-- tracksuit.md
|-- assets/
|   |-- __init__.py
|   `-- ingest.py      # The 7 assets, S3 writer, row checker
`-- sql/
    |-- copy_into_table.sql
    |-- count_run.sql
    `-- create_table.sql
```

---

## API Details

### Authentication

- The token goes in the `Authorization` header as is. Do not add a `Bearer` prefix.
- Tracksuit answers a Bearer prefix with 403. Its help docs are wrong on this point.
- The token is a JWT that an admin Tracksuit user makes. It has the view access of that user.
- The token expires after one year. The current one expires on 2027-11-19.
- The `token_expiry` check on `tracksuit_category_views` warns 30 days before expiry.
- To renew, an admin user of the shared team Tracksuit account makes a new token. Then update the Dagster+ secret.

### Rate limiting

- The limit is 5 requests per second for each Tracksuit user.
- Every token of that user shares the limit, so prod, branch deployments, and local runs share it.
- The API sends no `Retry-After` header.
- The client paces at 3 requests per second with 6 threads.
- Two runs together can pass the limit. Runs that use the same Tracksuit user must not overlap.
- The client retries 429, 500, 502, 503, 504, and connection errors. It makes 5 attempts.
- The backoff is 2, 4, 8, and 16 seconds, plus jitter. The wait never passes 30 seconds.
- The client fails immediately on 400, 401, 403, 404, and 422.
- An HTTP error response gives the API message and the `x-amzn-RequestId`, also after the last retry.
- A connection error or a response that is not JSON gives only the error type. There is no request id then.
- An unknown view returns 403, not 404.

### Parameters

- Tracksuit ignores unknown optional query parameters without an error.
- The request builder uses a fixed parameter set, and a test covers it.

### Pagination

- Paging uses a `next_token` cursor. The default page size is 1000.
- Every response seen so far fits on one page.

### Loading

- Each asset writes one JSON array file per view to S3, under the environment path and `tracksuit/<endpoint>/<wave>/<run_id>/`.
- One COPY of that folder appends to the table. The COPY loads all files or none.
- The COPY uses `ON_ERROR=ABORT_STATEMENT` and no `FORCE`. A retry of the same run skips the loaded files.
- The asset then counts the table rows with this `_run_id`. It raises if the count differs from the rows written.
- An asset with no rows creates its table and skips the COPY. The first wave has no significance rows.
- The `expected_rows` check (WARN) on each data asset compares the rows of each call with the expected rows (brands times metrics).
- The same check compares the window that Tracksuit returned with the requested window.

### Notes on what was NOT verified

- No load test has checked the rate limit.
- The release day of a wave is not known.
- The live checks returned no multi-page response.
- No check has confirmed the schedule tick time limit on Dagster+. The release check assumes about 60 seconds.
- Local runs of the 2026-04 and 2026-05 waves passed on 2026-11-23. The call counts and run times above come from them.
- The facts above come from live API checks on 2026-11-23.
