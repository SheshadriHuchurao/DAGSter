# Claude Analytics

Dagster pipelines for ingesting Claude Enterprise Analytics API data into the `CLAUDE_ANALYTICS` schema in Snowflake.

---

## Overview

This module pulls eight datasets from Anthropic (engagement, adoption, token-usage, and USD cost), stages the raw JSON in S3, and loads it into per-dataset VARIANT tables in Snowflake. A ninth pipeline snapshots the org's workspace keys as reference data for key-name attribution.

Six datasets come from the Claude Enterprise Analytics API; two (cost report and messages usage report) come from the Anthropic Admin API. The workspace keys snapshot also uses the Admin API.

Each dataset has its own four-asset chain (download -> S3 -> stage -> load) and its own daily schedule. Loads are partition-overwriting (delete-then-copy), so re-running a partition replaces the prior data for that day rather than appending. The workspace keys pipeline is an exception: it is unpartitioned and truncates the entire table on each run, because the endpoint returns a point-in-time snapshot with no date parameter.

### Data Sources

| Pipeline | API Platform | Endpoint | Description |
|----------|--------------|----------|-------------|
| User activity | Claude Enterprise Analytics | [`/v1/organizations/analytics/users`](https://support.claude.com/en/articles/13703965-claude-enterprise-analytics-api-reference-guide#h_eed6a0cea0) | Per-user engagement and seat utilization for a single day |
| Activity summary | Claude Enterprise Analytics | [`/v1/organizations/analytics/summaries`](https://support.claude.com/en/articles/13703965-claude-enterprise-analytics-api-reference-guide#h_ec6f14b952) | Org-wide daily engagement summary |
| Chat project usage | Claude Enterprise Analytics | [`/v1/organizations/analytics/apps/chat/projects`](https://support.claude.com/en/articles/13703965-claude-enterprise-analytics-api-reference-guide#h_ed8b384f5e) | Usage broken down by Claude project |
| Skill usage | Claude Enterprise Analytics | [`/v1/organizations/analytics/skills`](https://support.claude.com/en/articles/13703965-claude-enterprise-analytics-api-reference-guide#h_d07be5a494) | Per-skill adoption across surfaces |
| Connector usage | Claude Enterprise Analytics | [`/v1/organizations/analytics/connectors`](https://support.claude.com/en/articles/13703965-claude-enterprise-analytics-api-reference-guide#h_c011f333d0) | MCP/connector adoption |
| Token usage report | Claude Enterprise Analytics | [`/v1/organizations/analytics/usage_report`](https://support.claude.com/en/articles/13703965-claude-enterprise-analytics-api-reference-guide#h_b767fe7fc8) | Org-level token usage grouped by product, model, context window, and inference geo. No user dimension. |
| Cost report | Anthropic Admin API | [`/v1/organizations/cost_report`](https://platform.claude.com/docs/en/api/admin-api/usage-cost/get-cost-report) | Daily USD cost grouped by workspace and description (model, token type, context window, service tier, inference geo) |
| Messages usage report | Anthropic Admin API | [`/v1/organizations/usage_report/messages`](https://platform.claude.com/docs/en/api/admin-api/usage-cost/get-messages-usage-report) | Per-user token breakdown grouped by `account_id`, `api_key_id`, `service_account_id`, and model — the primary source for per-person token attribution |
| Workspace keys | Anthropic Admin API | [`/v1/organizations/api_keys`](https://platform.claude.com/docs/en/api/admin-api/apikeys/list-api-keys) | Daily snapshot of all org API keys (Anthropic calls them "api_keys"; we store them as `WORKSPACE_KEYS`). Used to resolve `api_key_id` → human-readable name for attribution |

### Source File Cadence

The upstream API has a published data-availability lag that the pipeline accommodates via partition `end_offset`:

- Engagement and adoption endpoints (users, summaries, projects, skills, connectors) have a documented three-day delay before a given day's data is considered final. The `daily_partitions_def` uses `end_offset=-3`, so each daily tick processes the partition for `today - 3 days`.
- The `usage_report`, `cost_report`, and `messages_usage_report` endpoints settle faster but can still amend recent days. All three use the `usage_report_partitions_def` (`end_offset=0`), and all three schedules re-materialize the last three days (offsets 1, 2, 3) on every tick to absorb late-arriving corrections.
- The `workspace_keys` pipeline is **unpartitioned**. The endpoint has no date parameter and always returns the current key list, so there are no historical partitions to backfill. Each daily run truncates and reloads the table with today's snapshot.

---

## Architecture

Each of the eight analytics datasets (and the workspace keys reference pipeline) follows the same four-asset chain:

```
Anthropic API --> local JSON dir --> S3 (per-date prefix) --> Snowflake stage --> COPY INTO Snowflake table
```

The four assets per dataset:

1. `claude_<dataset>_files` - paginates the endpoint for the partition date and writes one JSON file per page into a local temp dir. Existing files in the local dir are deleted first so a rerun does not mix old and new pages.
2. `claude_<dataset>_in_s3` - lists every object under `claude_analytics/<dataset>/<date>/` in S3 and deletes it, then uploads the freshly downloaded JSON files. Returns the per-date S3 prefix. (See "Per-partition overwrite" below.)
3. `claude_<dataset>_snowflake_stage` - creates the target table (`<column> VARIANT, _report_date DATE, _loaded_at TIMESTAMP_TZ`) if missing, and creates a Snowflake external stage pointed at the dataset's S3 root (parent of the date folder).
4. `claude_load_<dataset>_to_snowflake` - runs `DELETE FROM <table> WHERE _report_date = '<date>'`, then `COPY INTO` the table from the stage's `<date>/` subfolder. Each loaded row gets `_report_date = <partition_date>` and `_loaded_at = CURRENT_TIMESTAMP()`. The workspace keys load asset is the exception: it runs `TRUNCATE TABLE <table>` then `COPY INTO` with `_report_date` taken from the S3 prefix propagated through the asset chain (set once by `claude_workspace_keys_files`, carried forward so all four assets agree on the date even if the run crosses midnight).

### Per-partition overwrite

The pipeline is idempotent per partition by design:

- **S3** - before uploading, every object under `claude_analytics/<dataset>/<date>/` is listed via paginator and deleted (`delete_object` per key). Only the partition's prefix is touched; other dates are untouched. See [assets/usage_report.py:56-61](assets/usage_report.py#L56-L61) for the pattern (identical across all pipelines).
- **Snowflake** - the load asset runs [sql/delete_by_date.sql](sql/delete_by_date.sql) (`DELETE FROM <table> WHERE _report_date = '<date>'`) before [sql/copy_into_table.sql](sql/copy_into_table.sql) (`COPY INTO ... FORCE = TRUE`). The data lake table is therefore overwritten for the partition date on every run; no rows from prior loads of the same date survive.

The Admin API report schedules deliberately re-materialize the previous three partitions on each tick. Combined with the delete-then-copy load, late-arriving corrections from Anthropic overwrite prior loads in place.

---

## Snowflake Tables

All tables live in the `CLAUDE_ANALYTICS` schema. Every table shares the same shape: one `VARIANT` column holding the raw JSON record, plus `_report_date` and `_loaded_at` metadata columns.

| Table | VARIANT column | Source endpoint | Load Mode |
|-------|----------------|-----------------|-----------|
| `CLAUDE_ANALYTICS.USER_ACTIVITY` | `user_activity` | `/v1/organizations/analytics/users` | Overwrite by `_report_date` |
| `CLAUDE_ANALYTICS.ACTIVITY_SUMMARY` | `summary_data` | `/v1/organizations/analytics/summaries` | Overwrite by `_report_date` |
| `CLAUDE_ANALYTICS.CHAT_PROJECT_USAGE` | `project_data` | `/v1/organizations/analytics/apps/chat/projects` | Overwrite by `_report_date` |
| `CLAUDE_ANALYTICS.SKILL_USAGE` | `skill_data` | `/v1/organizations/analytics/skills` | Overwrite by `_report_date` |
| `CLAUDE_ANALYTICS.CONNECTOR_USAGE` | `connector_data` | `/v1/organizations/analytics/connectors` | Overwrite by `_report_date` |
| `CLAUDE_ANALYTICS.USAGE_REPORT` | `usage_report_data` | `/v1/organizations/analytics/usage_report` | Overwrite by `_report_date` |
| `CLAUDE_ANALYTICS.COST_REPORT` | `cost_report_data` | `/v1/organizations/cost_report` (Admin API) | Overwrite by `_report_date` |
| `CLAUDE_ANALYTICS.MESSAGES_USAGE_REPORT` | `messages_usage_report_data` | `/v1/organizations/usage_report/messages` (Admin API) | Overwrite by `_report_date` |
| `CLAUDE_ANALYTICS.WORKSPACE_KEYS` | `workspace_key_data` | `/v1/organizations/api_keys` (Admin API) — Anthropic's name for these; stored as `WORKSPACE_KEYS` internally | Full truncate + reload (current-state snapshot; no date parameter on the endpoint) |

Each raw table has a corresponding external stage (`<TABLE>_STAGE`) created on first run from the S3 dataset root.

### Metadata columns: `_report_date` vs `_loaded_at` (and `created_at`)

The two metadata columns are **not** the same value and should not be used interchangeably:

| Column | Meaning | Source | Changes on reload? |
|--------|---------|--------|--------------------|
| `_report_date` | The **data day** — the partition (UTC day) whose records this row belongs to | The Dagster partition key, written as a literal by the load (`'<partition_date>'::DATE`) | No — fixed to the partition; it is the key `delete_by_date` uses for idempotent overwrite |
| `_loaded_at` | The **wall-clock moment the `COPY INTO` ran** | `CURRENT_TIMESTAMP()` at load time | Yes — a new value on every (re)load of the same partition |

They routinely differ, often by **days**:

- A partition is normally fetched the morning *after* its day (e.g. `_report_date = 2026-06-21`, `_loaded_at = 2026-06-22 …`).
- The Admin-API schedules re-materialize the last three partitions every tick, so reloading `2026-06-21` three days later yields the same `_report_date = 2026-06-21` but `_loaded_at = 2026-06-24 …`.
- For "latest load wins" dedup within a day, pick `MAX(_loaded_at)` per `_report_date`. (Not needed for correctness — the delete-then-copy load leaves only one load's rows per partition — but useful when querying across a window that was backfilled.)

**Neither column is the event time.** `_report_date` is the ingestion day and `_loaded_at` is the write time; both are pipeline artifacts. For when an event actually happened — dormancy, last-seen, session timing — use the payload's own timestamp, e.g. `activity_feed_data:created_at::timestamp_tz` (a true UTC instant, microsecond precision, `Z`-suffixed). `_report_date` equals that timestamp's UTC date for the activity feed, but is only a coarse partition tag, not the source-of-truth event time.

---

## Jobs and Schedules

| Job | Schedule (ET) | Cron | Notes |
|-----|----------------|------|-------|
| `claude_workspace_keys_job` | 03:55 | `55 3 * * *` | Unpartitioned daily refresh — truncates and reloads with today's snapshot; runs first so key names are fresh for attribution. Idempotent via a date-scoped `run_key` (schedule tick retries cannot enqueue duplicate runs for the same day) |
| `claude_user_activity_job` | 04:00 | `0 4 * * *` | Partitioned schedule, one partition per tick (T-3) |
| `claude_activity_summary_job` | 04:05 | `5 4 * * *` | Partitioned schedule, one partition per tick (T-3) |
| `claude_chat_project_usage_job` | 04:10 | `10 4 * * *` | Partitioned schedule, one partition per tick (T-3) |
| `claude_skill_usage_job` | 04:15 | `15 4 * * *` | Partitioned schedule, one partition per tick (T-3) |
| `claude_connector_usage_job` | 04:20 | `20 4 * * *` | Partitioned schedule, one partition per tick (T-3) |
| `claude_usage_report_job` | 04:25 | `25 4 * * *` | Custom schedule, re-materializes T-1, T-2, T-3 every tick |
| `claude_cost_report_job` | 04:30 | `30 4 * * *` | Custom schedule, re-materializes T-1, T-2, T-3 every tick |
| `claude_messages_usage_report_job` | 04:35 | `35 4 * * *` | Custom schedule, re-materializes T-1, T-2, T-3 every tick |
All schedules run in `America/New_York`. The nine schedules are staggered by five minutes to avoid hitting the API in lockstep.

### Partitions and Backfill

Two `DailyPartitionsDefinition` instances are used, both starting at `2026-01-01`:

- `daily_partitions_def` - `end_offset=-3`, timezone `America/New_York`. Used by the five engagement jobs. Latest available partition is `today - 3 days`, matching the upstream three-day data-availability delay.
- `usage_report_partitions_def` - `end_offset=0`, timezone `UTC` (Anthropic snaps usage buckets to UTC day boundaries). Used by the usage-report, cost-report, and messages-usage-report jobs. Latest available partition is today.

Backfills are safe to rerun. Each partition is independently overwritten in both S3 and Snowflake, so a backfill that touches dates already loaded will cleanly replace them rather than duplicate.

---

## Module Structure

```
sharkninja/claude_analytics/
|-- __init__.py
|-- _api.py              # HTTP client: pagination, retries, per-endpoint fetchers
|-- _constants.py        # Schema, table, stage, S3 prefix, endpoint, schedule constants
|-- _snowflake.py        # Per-domain Snowflake client (create_table, delete_by_date, copy_into_table, truncate_table)
|-- claude_analytics.md
|-- definitions.py       # Wires assets, jobs, and schedules into a Definitions object
|-- assets/
|   |-- __init__.py
|   |-- activity_summary.py
|   |-- workspace_keys.py
|   |-- chat_project_usage.py
|   |-- connector_usage.py
|   |-- cost_report.py
|   |-- messages_usage_report.py
|   |-- skill_usage.py
|   |-- usage_report.py
|   |-- user_activity.py
|-- jobs/
|   |-- __init__.py      # Nine define_asset_job definitions
|-- partitions/
|   |-- __init__.py      # daily_partitions_def and usage_report_partitions_def
|-- sql/
|   |-- copy_into_table.sql
|   |-- create_table.sql
|   |-- delete_by_date.sql
```

---

## API Details

### Authentication

All endpoints use the `x-api-key` request header, but with two different keys:

- The six Enterprise Analytics endpoints use a Claude Enterprise Analytics API key (`CLAUDE_USAGE_API_KEY`). It must be created by an Enterprise Primary Owner under Analytics > API keys with the Analytics API access toggle enabled.
- The three Admin API endpoints (cost report, messages usage report, workspace keys) use an Anthropic org Admin API key (`CLAUDE_ADMIN_API_KEY`). All three additionally send the `anthropic-version: 2023-06-01` header. Only org members with the admin role can provision Admin API keys in the Claude Console.

### Pagination

Most endpoints use cursor-based pagination via a `page` query parameter that echoes the previous response's `next_page` value. `summaries` is the only single-shot endpoint. The workspace keys endpoint uses a different cursor scheme (`after_id`/`last_id`). All paginated endpoints share a `time.sleep(0.2)` inter-page throttle.

| Endpoint | Reader | Date param(s) | Page size | Cursor | Rows path in response | Output files |
|----------|--------|---------------|-----------|--------|-----------------------|--------------|
| `/v1/organizations/analytics/users` | `fetch_paginated_endpoint` ([_api.py:92-152](_api.py#L92-L152)) | `date=<partition>` | `limit=1000` | `page=<next_page>` | `data` | `user_activity_page_<N>.json` |
| `/v1/organizations/analytics/summaries` | `fetch_activity_summary` ([_api.py:174-213](_api.py#L174-L213)) | `starting_date=<partition>` | n/a (single request) | n/a | `data` (falls back to wrapping the whole response in a list) | `activity_summary.json` |
| `/v1/organizations/analytics/apps/chat/projects` | `fetch_paginated_endpoint` ([_api.py:92-152](_api.py#L92-L152)) | `date=<partition>` | `limit=1000` | `page=<next_page>` | `data` | `chat_project_usage_page_<N>.json` |
| `/v1/organizations/analytics/skills` | `fetch_paginated_endpoint` ([_api.py:92-152](_api.py#L92-L152)) | `date=<partition>` | `limit=1000` | `page=<next_page>` | `data` | `skill_usage_page_<N>.json` |
| `/v1/organizations/analytics/connectors` | `fetch_paginated_endpoint` ([_api.py:92-152](_api.py#L92-L152)) | `date=<partition>` | `limit=1000` | `page=<next_page>` | `data` | `connector_usage_page_<N>.json` |
| `/v1/organizations/analytics/usage_report` | `fetch_usage_report` ([_api.py:332-350](_api.py#L332-L350)) | `starting_at` / `ending_at` (ISO-8601 UTC, one-day window) | server-controlled | `page=<next_page>` | `data[*].results` flattened across buckets | `usage_report_page_<N>.json` |
| `/v1/organizations/cost_report` | `fetch_cost_report` ([_api.py:391-416](_api.py#L391-L416)) | `starting_at` / `ending_at` (ISO-8601 UTC, one-day window) + `bucket_width=1d` | server-controlled | `page=<next_page>` (only when `has_more`) | `data[*].results` flattened across buckets | `cost_report_page_<N>.json` |
| `/v1/organizations/usage_report/messages` | `fetch_messages_usage_report` ([_api.py](_api.py)) | `starting_at` / `ending_at` (ISO-8601 UTC, one-day window) + `bucket_width=1d` | server-controlled | `page=<next_page>` (only when `has_more`) | `data[*].results` flattened across buckets | `messages_usage_report_page_<N>.json` |
| `/v1/organizations/api_keys` | `fetch_workspace_keys` ([_api.py](_api.py)) | none (point-in-time snapshot) | `limit=100` | `after_id=<last_id>` (only when `has_more`) | `data` (flat list) | `workspace_keys_page_<N>.json` |

Notes:

- The generic reader (`fetch_paginated_endpoint`), `fetch_usage_report`, and `fetch_cost_report` terminate when the response signals no further pages **or** the rows array for that page is empty.
- The local temp dir is emptied of `*.json` before fetching, so reruns of the same partition do not produce stale or mixed-page files.
- `usage_report` always sends `group_by[]=[product, model, context_window, inference_geo]`; `cost_report` sends `group_by[]=[workspace_id, description]`; `messages_usage_report` sends `group_by[]=[account_id, api_key_id, service_account_id, model]`. Pagination still uses the same `page` cursor convention.
- `cost_report` and `messages_usage_report` follow the Admin API pagination contract: they advance to `next_page` only while the response's `has_more` flag is true.
- `workspace_keys` uses a distinct cursor scheme: the response includes `has_more`, `first_id`, and `last_id` (no `next_page`). The fetcher passes `after_id=<last_id>` on subsequent requests to page forward.

### Rate limiting and retries

The HTTP client (`_request_with_retries` in [_api.py:442-498](_api.py#L442-L498)) retries on 429 (rate limit) and 503 (service unavailable):

- Maximum attempts: 3.
- On 429/503: waits `Retry-After` seconds if the header is present and numeric; otherwise 60s for 429 and 30s for 503.
- On network exceptions (any `requests.RequestException`): waits `30 * attempt` seconds (30, 60, 90).
- Any other status code is returned immediately to the caller, which raises via `response.raise_for_status()`.
- Per-request timeout: 60 seconds.

### Per-endpoint quirks

- **Usage report** sends `starting_at` and `ending_at` as ISO-8601 UTC instants (one-day window). The response is a list of time buckets; for a one-day window there is exactly one bucket and the loader flattens `bucket.results` into the JSON written to S3. The pipeline always groups by `product`, `model`, `context_window`, and `inference_geo`. Note: `inference_geo` is `"not_available"` for models released before February 2026 (prior to Opus 4.6 / Sonnet 4.6), so that column will be null in Snowflake for older model rows.
- **Cost report** uses the same one-day-window flattening as usage report, plus `bucket_width=1d` and `group_by[]=[workspace_id, description]`. It is on the Admin API, so it sends the Admin key and the `anthropic-version` header, and it advances pages only while `has_more` is true. The `amount` field is a decimal string in USD dollars (e.g. `"56.1552"` = $56.16); `currency` is always `"USD"`. Note: the upstream API reference describes `amount` as the lowest currency unit (cents), but the values observed in `CLAUDE_ANALYTICS.COST_REPORT` (verified 2026-06-06 against the 2026-06-04 and 2026-06-05 partitions) are dollars — downstream dbt must **not** divide by 100. Each `amount` is reported per (model, token_type, context_window, service_tier, inference_geo, workspace_id); the default workspace is reported as `workspace_id = null`.
- **Messages usage report** uses the same one-day-window flattening as cost report. Groups by `account_id`, `api_key_id`, `service_account_id`, and `model` to produce per-identity, per-model token rows. `account_id` is the Anthropic internal user ID for Enterprise chat users — join to `USER_ACTIVITY.user_activity:user:id` to resolve to email. `api_key_id` identifies programmatic API usage — join to `WORKSPACE_KEYS.workspace_key_data:id` to get the key name. Advances pages only while `has_more` is true.
- **workspace keys** has no date parameter; it returns the org's current workspace key list as a point-in-time snapshot. Pagination uses `after_id`/`last_id` cursors (not `page`/`next_page`). The response includes `has_more`, `first_id`, and `last_id`; the fetcher passes `after_id=<last_id>` to advance. Used to resolve `api_key_id` → human-readable name for downstream attribution queries.
- **Activity summary** sends only `starting_date` (no `ending_date`), which returns a single-day summary. If the API returns `{"data": [...]}`, the loader stores the inner array; otherwise it wraps the response in a list before serializing.
- **All paginated endpoints** delete the local temp dir's existing JSON files before fetching, so a retry within the same partition does not produce stale or mixed-page files.
