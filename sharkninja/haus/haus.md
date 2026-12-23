# Haus

Dagster pipelines that ingest geo-lift experiment results and cMMM plan scenarios and past performance from the Haus APIs into the `HAUS` schema in Snowflake.

---

## Overview

This module pulls the organization's experiment list (metadata) from the Haus Public API, then fetches each experiment's detailed KPI readouts, nests the detail inside each experiment object, and appends the whole payload to Snowflake as raw JSON. The data flows API -> memory -> S3 -> Snowflake; the pipeline never writes to local disk. Each run appends a fresh snapshot, so experiment results can be tracked over time.

A second, independent pipeline runs once a week. It calls the Haus Scenario Planner API. It stores the default cMMM plan scenario of each country x product line model. Haus computes a scenario on request and does not keep it. The weekly snapshot is the only history of the projections.

A third pipeline also runs once a week. It calls the Haus Past Performance API. It stores what each channel spent and returned over the last four whole weeks, for each country x product line model.

### Data Sources

| Pipeline | Source | Object | Description |
|----------|--------|--------|-------------|
| Haus experiments | Haus Public API (`https://geolift.apis.haus`, HTTP Basic auth) | `GET /v1/experiments` | Experiment list: one metadata object per experiment (id, name, status, dates, structure, type) |
| Haus experiments | Haus Public API | `GET /v1/experiments/{experiment_id}` | Detailed KPI readouts for one experiment (lift %, standard error, spend, CPIA, per-cell results) |
| Haus plan scenarios | Haus Scenario Planner API (`https://public-api.haus.io`, Bearer auth) | `POST /v1/plans/scenarios` | One cMMM scenario per model: baseline vs optimized spend per channel, projected KPI, organic/paid summary |
| Haus past performance | Haus Past Performance API (`https://public-api.haus.io`, Bearer auth) | `POST /v1/past-performance` | Spend, returns, iROAS and CPIA per channel over a past window, one response per model |

---

## Architecture

A four-asset chain pulls, stages, and appends the data once per run. The experiment list returns metadata objects; for each, the detail endpoint is called and the result nested under `experiment_results`.

```
Haus API: GET /v1/experiments          (list of experiment objects)
   |
   |  for each experiment: GET /v1/experiments/{id}
   |  nest detail under experiment_results (null if 404 / no results yet)
   v
haus_experiments_fetch                  (list[dict] in memory, no local file)
   |
   |  json.dumps -> upload_fileobj
   v
haus_experiments_in_s3                  (s3://<bucket>/haus/experiments/<run-ts>/experiments.json)
   |
   |  CREATE TABLE / FILE FORMAT (if not exists) + CREATE OR REPLACE STAGE over the prefix
   v
haus_experiments_snowflake_stage        (HAUS.EXPERIMENTS_STAGE)
   |
   |  COPY INTO (append, only this run's file)
   v
haus_load_experiments_to_snowflake      (HAUS.EXPERIMENTS)
```

Each run writes its own timestamped object (`haus/experiments/<run-ts>/experiments.json`), so S3 retains the full history of snapshots and the COPY targets only the new file. The stage spans the whole `haus/experiments` prefix.

Per run, the chain:

1. Lists all experiments for the org, then fetches each one's detail. Experiments with no results yet (status `design_ready`, `created`, `upcoming`) return 404 and are kept as a row with `experiment_results` set to null rather than aborting the run.
2. Serializes the records to a single JSON array and uploads it directly to S3 via `upload_fileobj`.
3. Creates the `HAUS.EXPERIMENTS` table, the JSON file format, and a stage over the S3 prefix (all idempotent).
4. `COPY INTO` the table, appending one row per experiment with the load timestamp.

---

### Plan scenarios

```
Haus API: POST /v1/plans/scenarios     (one request per country x product line)
   |
   |  404 = no serving model for that combination -> skipped
   |  json.dumps -> upload_fileobj
   v
haus_plan_scenarios_in_s3               (s3://<bucket>/haus/plan_scenarios/<run-ts>/plan_scenarios.json)
   |
   |  CREATE TABLE / FILE FORMAT (if not exists) + CREATE OR REPLACE STAGE
   |  COPY INTO (append, only this run's file)
   v
haus_load_plan_scenarios_to_snowflake   (HAUS.PLAN_SCENARIOS)
```

Per run, the chain:

1. Computes the plan window: the next 4 whole Monday-to-Sunday weeks after the run date. Haus rejects a plan that starts today or earlier.
2. Requests the default scenario of each model in `_constants.py`. That is 52 models: 13 product lines in each of US, GB, DE and FR. Only 16 are served today (US 13, GB 3).
3. Sends only `start_date`, `end_date`, `optimized_kpi`, `country` and `product_line`. Haus plans the model's own reference-period spend.
4. Requests each model on its own. A `404` (no serving model) is skipped with a warning.
5. Logs any other failure as an error and leaves that model out.
6. Such failures are a `422`, a `5xx`, a connection error, or a `200` with no scenario.
   The client retries `429`, `5xx`, connection errors and timeouts. It does not retry a `422` or an empty `200`.
7. One bad model cannot cost the snapshot of the other models.
8. Lists the skipped and failed models in the asset metadata (`models_not_serving`, `models_failed`) next to `models_loaded` and `models_loaded_keys`.
9. Fails the run when no model returns a scenario, or at once when Haus rejects the token (`401` or `403`), since every other model would fail the same way.
10. The asset uploads the records as one JSON array to S3. The load asset appends them to `HAUS.PLAN_SCENARIOS`.

Haus has no model-list endpoint, so every country and product line is requested. A model Haus does not serve answers `404` and is skipped. A model Haus turns on is picked up with no code change. DE and FR KPIs use the `_no_tt_` suffix, except crispi, dcc and frozen_treats, which use `_without_tt_`.

---

## Snowflake Tables

Three tables in the `HAUS` schema, all loaded by append (`COPY INTO`) so every run's snapshot is retained for history. The per-run load omits `FORCE`. Each run writes a unique file path, so every snapshot loads. Snowflake skips a loaded file on a step retry. Thus the load is idempotent. A full rebuild from S3 sets `FORCE = TRUE` (see below).

| Table | Column | Type | Notes |
|-------|--------|------|-------|
| `HAUS.EXPERIMENTS` | `experiment_id` | `STRING` | Pulled out of the JSON for filtering/joining |
| | `json_data` | `VARIANT` | The whole experiment object (metadata + nested `experiment_results`); the pure API payload |
| | `_retrieved_at` | `TIMESTAMP_TZ` | When the Haus API was called (stamped at fetch, stored in the S3 file, survives replay) |
| | `_loaded_at` | `TIMESTAMP_TZ` | When the row entered Snowflake (the COPY time; changes on a reload) |
| `HAUS.PLAN_SCENARIOS` | `country` | `STRING` | ISO 3166-1 alpha-2 country of the model |
| | `product_line` | `STRING` | Product line of the model (for example `air_fryer`) |
| | `optimized_kpi` | `STRING` | KPI the scenario optimizes (for example `cmmm_air_fryer_total_sales`) |
| | `request` | `VARIANT` | The request body that was sent |
| | `json_data` | `VARIANT` | The scenario exactly as returned (the API's `data` object) |
| | `_retrieved_at` | `TIMESTAMP_TZ` | When the run called the Haus API |
| | `_loaded_at` | `TIMESTAMP_TZ` | When the row entered Snowflake |
| `HAUS.PAST_PERFORMANCE` | `country` | `STRING` | ISO 3166-1 alpha-2 country of the model |
| | `product_line` | `STRING` | Product line of the model |
| | `kpi` | `STRING` | KPI that was requested (for example `cmmm_fan_total_sales`) |
| | `request` | `VARIANT` | The request body that was sent, with the window |
| | `json_data` | `VARIANT` | The past performance exactly as returned (the API's `data` object) |
| | `_retrieved_at` | `TIMESTAMP_TZ` | When the run called the Haus API |
| | `_loaded_at` | `TIMESTAMP_TZ` | When the row entered Snowflake |

`HAUS.PLAN_SCENARIOS` holds one row per model per run. Inside `json_data`, `spend_table_data` and `results_by_kpi.<kpi>.table_data` are objects keyed by `channel_key`. A `channel_key` is a Haus channel UUID. The API returns no channel name.
A channel key belongs to one model. A name mapping must come from Haus.
The latest snapshot uses `_retrieved_at`, not `_loaded_at`. A rebuild resets `_loaded_at` on every row.

For revenue KPIs, `baseline_cpia`, `projected_cpia`, `baseline_mcpa` and `projected_mcpa` are always null. `*_iroas` is null for a channel with no spend.

Channel-level rows for the latest snapshot:

```sql
SELECT
    s.country,
    s.product_line,
    ch.key AS channel_key,
    ch.value:baseline_total_spend::float AS baseline_total_spend,
    ch.value:optimized_total_spend::float AS optimized_total_spend,
    kpi.value:projected_total_amount::float AS projected_total_amount
FROM haus.plan_scenarios AS s,
    LATERAL FLATTEN(input => s.json_data:spend_table_data) AS ch,
    LATERAL FLATTEN(
        input => GET(s.json_data:results_by_kpi, s.optimized_kpi):table_data
    ) AS kpi
WHERE kpi.key = ch.key
QUALIFY s._retrieved_at = MAX(s._retrieved_at) OVER ();
```

`HAUS.PAST_PERFORMANCE` holds one row per model per run. Inside `json_data`, `results_by_kpi.<kpi>.channels` is an object keyed by channel name (for example `influencer_fan`). Each channel has `daily_spend`, `total_spend`, `daily_returns`, `total_returns`, `iroas` and `cpia`. The `daily_*` values are the average per day, so `total_spend` is `daily_spend` times the days in the window. `iroas` and `cpia` are null when a channel has no spend or the KPI does not report them.

Channel rows for the latest snapshot:

```sql
SELECT
    p.country,
    p.product_line,
    p.json_data:start_date::date AS start_date,
    p.json_data:end_date::date AS end_date,
    ch.key AS channel,
    ch.value:total_spend::float AS total_spend,
    ch.value:total_returns::float AS total_returns,
    ch.value:iroas::float AS iroas
FROM haus.past_performance AS p,
    LATERAL FLATTEN(
        input => GET(p.json_data:results_by_kpi, p.kpi):channels
    ) AS ch
QUALIFY p._retrieved_at = MAX(p._retrieved_at) OVER ();
```

Current state of the experiments table is the latest snapshot per experiment:

```sql
SELECT *
FROM data_lake.haus.experiments
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY experiment_id ORDER BY _loaded_at DESC
) = 1;
```

The detail is queryable inside the VARIANT, for example:

```sql
SELECT
    experiment_id,
    json_data:name::string AS name,
    json_data:experiment_results:kpis[0]:readout_point:final:A:lift_percentage::float AS lift_pct_a
FROM data_lake.haus.experiments
WHERE json_data:experiment_results IS NOT NULL;
```

Dates (`start_date`, `end_date`) are stored as strings in the Haus GMT format (e.g. `Fri, 24 Feb 2023 00:00:00 GMT`); parse downstream if real timestamps are needed.

### Rebuilding from S3

S3 is the durable replay layer: every run's snapshot is kept under `haus/experiments/<run-ts>/`. If `HAUS.EXPERIMENTS` is lost, reload the full history by copying the whole prefix (rather than a single file):

```sql
COPY INTO data_lake.haus.experiments
    (experiment_id, json_data, _retrieved_at, _loaded_at)
FROM (
    SELECT
        $1:experiment_id::string,
        OBJECT_DELETE($1, '_retrieved_at'),
        $1:_retrieved_at::timestamp_tz,
        CURRENT_TIMESTAMP()
    FROM @data_lake.haus.experiments_stage
)
FILE_FORMAT = (FORMAT_NAME = 'data_lake.haus.haus_json_format')
FORCE = TRUE;
```

The original `_retrieved_at` is preserved (it lives in the S3 files), but `_loaded_at` is stamped with the reload time, not the original load time.

`HAUS.PLAN_SCENARIOS` is rebuilt the same way from `haus/plan_scenarios/`. Its files nest the scenario under `scenario` next to `request`, so the mapping differs:

```sql
COPY INTO haus.plan_scenarios
    (country, product_line, optimized_kpi, _retrieved_at, request, json_data, _loaded_at)
FROM (
    SELECT
        $1:country::string,
        $1:product_line::string,
        $1:optimized_kpi::string,
        $1:_retrieved_at::timestamp_tz,
        $1:request,
        $1:scenario,
        CURRENT_TIMESTAMP()
    FROM @haus.plan_scenarios_stage
)
FILE_FORMAT = (FORMAT_NAME = 'haus.haus_json_format')
FORCE = TRUE;
```

### Past performance

```
Haus API: POST /v1/past-performance     (one request per country x product line)
   |
   |  404 = no serving model for that combination -> skipped
   |  json.dumps -> upload_fileobj
   v
haus_past_performance_in_s3              (s3://<bucket>/haus/past_performance/<run-ts>/past_performance.json)
   |
   |  CREATE TABLE / FILE FORMAT (if not exists) + CREATE OR REPLACE STAGE
   |  COPY INTO (append, only this run's file)
   v
haus_load_past_performance_to_snowflake  (HAUS.PAST_PERFORMANCE)
```

The chain works like plan scenarios, with these differences:

1. The window is the last 4 whole weeks, ending two weeks before the last complete week. Haus data lags about a week, so the extra week covers a late refresh. A model with older data answers `422` and is reported as failed.
2. Each request sends `start_date`, `end_date`, `kpis` (one KPI), `country` and `product_line`. A request that mixes KPIs of different models gets `404`.
3. The window must span at least 7 days and start on a Monday. Haus rejects a window outside the models' data range.
4. The same 52 models are requested. Only the models Haus serves load. Models Haus does not serve answer `404` and are skipped.
5. The token is `HAUS_PAST_PERFORMANCE_TOKEN`. The Plans token gets `403` on this endpoint.

Overlapping windows across runs are deliberate. Haus can restate past weeks when it retrains a model, so each snapshot keeps `request` (with the window) and `_retrieved_at`.

---

## Jobs and Schedules

| Job | Selection | Schedule | Cron | Timezone |
|-----|-----------|----------|------|----------|
| `haus_ingest` | The four experiments assets | `haus_daily_schedule` | `0 0 * * *` | America/New_York |
| `haus_plan_scenarios` | The two plan scenarios assets | `haus_plan_scenarios_weekly_schedule` | `0 6 * * 1` | America/New_York |
| `haus_past_performance` | The two past performance assets | `haus_past_performance_weekly_schedule` | `0 7 * * 1` | America/New_York |

All pipelines are unpartitioned. Each run pulls the full current set. Plan scenarios and past performance run weekly, an hour apart. The models report in whole weeks. A daily run would store the same window seven times.

---

## Module Structure

```
sharkninja/haus/
|-- __init__.py
|-- _api.py            # Experiments API client: Basic auth, list + detail, retries
|-- _plans_api.py      # Scenario Planner API client: Bearer auth, one POST per model
|-- _past_performance_api.py  # Past Performance API client: Bearer auth, one POST per model
|-- _s3.py             # upload_json_snapshot / upload_model_snapshot: one JSON file per run
|-- _constants.py      # schema/table/stage names, endpoints, org_id, schedule
|-- _snowflake.py      # Client(BaseClient): create / copy for all three tables
|-- assets/
|   |-- __init__.py
|   |-- experiments.py  # fetch -> in_s3 -> stage -> load
|   |-- plan_scenarios.py  # in_s3 -> load
|   |-- past_performance.py  # in_s3 -> load
|-- sql/
|   |-- create_table.sql
|   |-- copy_into_table.sql
|   |-- create_plan_scenarios_table.sql
|   |-- copy_into_plan_scenarios_table.sql
|   |-- create_past_performance_table.sql
|   |-- copy_into_past_performance_table.sql
|-- haus.md
```

---

## API Details

Base URL: `https://geolift.apis.haus`

### Authentication

HTTP Basic authentication with a `token_id` / `token_secret` pair created in the Haus app (Settings -> Organization -> Token Management). The pair is read at runtime from the `HAUS_TOKEN_ID` and `HAUS_TOKEN_SECRET` environment variables and passed as `requests` basic auth. The `org_id` query parameter (required on every call) is a non-secret organization identifier held as a constant in `_constants.py`.

### Endpoints

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/v1/experiments?org_id=...` | List experiments (returns metadata objects, not bare ids) |
| GET | `/v1/experiments/{experiment_id}?org_id=...` | Detailed results for one experiment |

Experiments that have not produced results yet return `404` on the detail endpoint; these are skipped (kept with a null `experiment_results`) rather than treated as errors.

### Pagination

None. The list endpoint returns all experiments in a single `data` array.

### Rate Limiting

The Haus docs publish no rate-limit policy. The client retries up to 5 times on `429` and `5xx` responses, connection errors and timeouts. It honors a `Retry-After` header when present. Otherwise it backs off for `2 ** attempt` seconds.

### Scenario Planner API

Base URL: `https://public-api.haus.io`. Bearer authentication with a `haus_sk_` token that has the **Plans** scope, read at runtime from the `HAUS_PLANS_TOKEN` environment variable.

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/v1/plans/scenarios` | Computes one cMMM scenario and returns it as `{"data": {...}}`; nothing is saved in Haus |

Request rules observed against the live API:

- `start_date`, `end_date` and `optimized_kpi` are required. `country` defaults to `US`.
- `start_date` must be after today, and the plan must cover whole Monday-to-Sunday weeks within the model's forecast horizon.
- KPI names are `cmmm_<product_line>_total_sales` in US and GB.
- DE and FR use a `_no_tt_` suffix.
- DE and FR use `_without_tt_` for crispi, dcc and frozen_treats. No model serves them yet.
- `optimization_type` is one of `KPI` (default), `MER`, `IROAS`, `CAC`, `CPIA`; every type except `KPI` also needs `efficiency_target`.
- `404` means no model serves that KPI, country and product line. `422` means the request is invalid, and the body names the field.

The limit is 60 requests per minute per token. A run sends 52 requests one after another. Each takes about 3 seconds, so a run takes about 2.5 minutes.

The client shares the experiments retry. It retries `429`, `5xx`, connection errors, timeouts and truncated responses. It honors `Retry-After` between 1 and 300 seconds.

There is no endpoint that lists models, countries or channels, which is why every country and product line is requested.

### Past Performance API

Same base URL and Bearer authentication, with a token that has the **Past Performance** scope, read at runtime from the `HAUS_PAST_PERFORMANCE_TOKEN` environment variable.

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/v1/past-performance` | Returns one model's channel spend and returns over a past window as `{"data": {...}}` |

Request rules observed against the live API:

- `start_date`, `end_date` and `kpis` (a list) are required. `country` defaults to `US`. `product_line` is sent on every request.
- All KPIs in one request must belong to the same model, so the client sends one KPI per request.
- The window must start on a Monday, cover whole weeks and span at least 7 days.
- The window must sit inside the model's data range (from 2025-04-07). Older models end earlier and answer `422` with the range.
- KPI names follow the plan scenarios rules (`cmmm_<product_line>_total_sales`, with `_no_tt_` or `_without_tt_` in DE and FR).
- `404` means no model serves that KPI, country and product line. `422` means the request is invalid, and the body names the field.

As of 2026-12-07, 18 of the 52 models serve: US 12 and GB 6. All DE and FR models answer `404`. The US `outdoor` model has data only up to 2026-09-20, so it answers `422` for a recent window. It is listed in `models_failed` every week; this is expected until Haus retrains it.
