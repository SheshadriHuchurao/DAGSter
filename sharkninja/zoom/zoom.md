# Zoom

Dagster pipelines for ingesting Zoom Contact Center and Quality Management data into the `ZOOM` schema in Snowflake.

---

## Overview

This module pulls daily exports from Zoom's Contact Center and Quality Management APIs, lands them in S3 as compressed CSV, and merges or copies them into Snowflake. Most assets are partitioned by day (start `2024-07-09`); the assets that describe current org and contact-center state (user profiles, skills and queues; and the configuration dimensions queues, flows, dispositions, system statuses and business hours) are unpartitioned, and append a snapshot stamped with `_loaded_at` on every run. Two of the jobs (`engagement_train`, `engagement_transcript`) run a second time per day on a delayed schedule to recapture engagements that close late.

Each configuration data set gets its own job: no data flows between these endpoints, unlike the `*_train` bundles, whose child assets need a parent's ID list. Every configuration data set here is authorized and has been verified field by field against a real response, so each one is scheduled. Two further data sets, closure sets and address books, are held back until their Zoom scopes are granted: `contact_center:read:list_closure_hours:admin`, and `contact_center:read:list_address_book_units:admin` for the units listing that the address-book endpoint requires a `unit_id` from.

### Data Sources

| Pipeline | API Platform | Endpoint | Description |
|----------|--------------|----------|-------------|
| agent_performance | Zoom Contact Center | [`/contact_center/analytics/dataset/historical/agent_performance`](https://developers.zoom.us/docs/api/contact-center/#tag/reports-v2cx-analytics/GET/contact_center/analytics/dataset/historical/agent_performance) | Per-agent handled/transfer/wrap-up counts and durations |
| agent_status | Zoom Contact Center | [`/contact_center/analytics/agents/status_history`](https://developers.zoom.us/docs/api/contact-center/#tag/reports/GET/contact_center/analytics/agents/status_history) | Agent status change history (Ready, Not Ready, etc.) |
| business_hour | Zoom Contact Center | [`/contact_center/business_hours`](https://developers.zoom.us/docs/api/contact-center/#tag/operating-hours/GET/contact_center/business_hours) | Recurring weekly opening times |
| disposition | Zoom Contact Center | [`/contact_center/dispositions`](https://developers.zoom.us/docs/api/contact-center/#tag/dispositions/GET/contact_center/dispositions) | Disposition (call-outcome) definitions |
| engagement | Zoom Contact Center | [`/contact_center/engagements/{engagementId}`](https://developers.zoom.us/docs/api/contact-center/#tag/engagements/GET/contact_center/engagements/{engagementId}) | Engagement detail per engagement ID |
| engagement_event | Zoom Contact Center | [`/contact_center/engagements/{engagementId}/events`](https://developers.zoom.us/docs/api/contact-center/#tag/engagements/GET/contact_center/engagements/{engagementId}/events) | Per-engagement event timeline (voice/video only) |
| engagement_log | Zoom Contact Center | [`/contact_center/analytics/log/historical/engagement`](https://developers.zoom.us/docs/api/contact-center/#tag/reports-v2cx-analytics/GET/contact_center/analytics/log/historical/engagement) | Historical engagement-level log records |
| engagement_report | Zoom Contact Center | [`/contact_center/analytics/historical/details/metrics`](https://developers.zoom.us/docs/api/contact-center/#tag/reports/GET/contact_center/analytics/historical/details/metrics) | Engagement-level metrics, pulled per channel |
| engagement_transcript | Zoom Contact Center | [`/contact_center/engagements/transcripts/download/{transcriptId}`](https://developers.zoom.us/docs/api/contact-center/#tag/engagements) | Engagement transcript bodies (download endpoint) |
| flow | Zoom Contact Center | [`/contact_center/flows`](https://developers.zoom.us/docs/api/contact-center/#tag/flows/GET/contact_center/flows) | IVR flow roster with entry points and versions |
| flow_performance | Zoom Contact Center | [`/contact_center/analytics/dataset/historical/flow_performance`](https://developers.zoom.us/docs/api/contact-center/#tag/reports-v2cx-analytics/GET/contact_center/analytics/dataset/historical/flow_performance) | Per-flow offered/handled counts and durations |
| interaction | Zoom Quality Management | [`/qm/interactions`](https://developers.zoom.us/docs/api/quality-management/#tag/interactions/GET/qm/interactions) | Interaction summaries (voice/video QM) |
| interaction_detail | Zoom Quality Management | [`/qm/interactions/{interactionId}`](https://developers.zoom.us/docs/api/quality-management/#tag/interactions/GET/qm/interactions/{interactionId}) | Full interaction transcripts and analysis per ID |
| journey | Zoom Contact Center | [`/contact_center/analytics/log/historical/journey`](https://developers.zoom.us/docs/api/contact-center/#tag/reports-v2cx-analytics/GET/contact_center/analytics/log/historical/journey) | End-to-end engagement journey across systems |
| operation_log | Zoom Contact Center | [`/contact_center/reports/operation_logs`](https://developers.zoom.us/docs/api/contact-center/#tag/reports-v2-cx-analytics/get/contact_center/reports/operation_logs) | Configuration/operation audit log (operator, action, object) |
| outbound_dialer_performance | Zoom Contact Center | [`/contact_center/analytics/dataset/historical/outbound_dialer_performance`](https://developers.zoom.us/docs/api/contact-center/#tag/reports-v2cx-analytics/GET/contact_center/analytics/dataset/historical/outbound_dialer_performance) | Outbound dialer campaign engagement stats |
| queue | Zoom Contact Center | [`/contact_center/queues`](https://developers.zoom.us/docs/api/contact-center/#tag/queues/GET/contact_center/queues) | Queue roster with agent and supervisor counts |
| queue_performance | Zoom Contact Center | [`/contact_center/analytics/dataset/historical/queue_performance`](https://developers.zoom.us/docs/api/contact-center/#tag/reports-v2cx-analytics/GET/contact_center/analytics/dataset/historical/queue_performance) | Per-queue offered/handled/abandon counts and durations |
| recording | Zoom Contact Center | [`/contact_center/recordings`](https://developers.zoom.us/docs/api/contact-center/#tag/recordings/GET/contact_center/recordings) | Engagement-recording metadata and download URLs |
| recording_transcript | Zoom Contact Center | [`/contact_center/recording/transcripts/download/{recordingId}`](https://developers.zoom.us/docs/api/contact-center/#tag/recordings) | Recording transcript download per recording ID and channel |
| survey | Zoom Contact Center | [`/contact_center/engagements/{engagementId}/survey`](https://developers.zoom.us/docs/api/contact-center/#tag/engagements/GET/contact_center/engagements/{engagementId}/survey) | Post-engagement survey result per engagement |
| system_status | Zoom Contact Center | [`/contact_center/system_statuses`](https://developers.zoom.us/docs/api/contact-center/#tag/agent-statuses/GET/contact_center/system_statuses) | Agent-status definitions, the dimension for `agent_statuses` |
| time_sheet | Zoom Contact Center | [`/contact_center/analytics/agents/time_sheets`](https://developers.zoom.us/docs/api/contact-center/#tag/reports/GET/contact_center/analytics/agents/time_sheets) | Per-agent daily ready/not-ready/occupied durations |
| user_profile | Zoom Contact Center | [`/contact_center/users`](https://developers.zoom.us/docs/api/contact-center/#tag/users/GET/contact_center/users) | Contact Center user roster and roles |
| user_queue | Zoom Contact Center | [`/contact_center/users/{userId}/queues`](https://developers.zoom.us/docs/api/contact-center/#tag/users/GET/contact_center/users/{userId}/queues) | Queue assignments per user |
| user_skill | Zoom Contact Center | [`/contact_center/users/{userId}/skills`](https://developers.zoom.us/docs/api/contact-center/#tag/users/GET/contact_center/users/{userId}/skills) | Skill assignments and proficiency per user |
| variable_log | Zoom Contact Center | [`/contact_center/variable_logs`](https://developers.zoom.us/docs/api/contact-center/#tag/variables/GET/contact_center/variable_logs) | Flow-variable values logged during engagements |
| voice_call | Zoom Contact Center | [`/contact_center/voice_calls`](https://developers.zoom.us/docs/api/contact-center/#tag/logs/GET/contact_center/voice_calls) | Voice-call leg log records |

---

## Architecture

Three pipeline shapes are used in this module.

1. Single-asset pipeline (`*_pipeline`). One asset performs the full API -> S3 -> Snowflake MERGE for endpoints that return a flat list per day. Used by `agent_performance`, `engagement_log`, `flow_performance`, `journey`, `operation_log`, `outbound_dialer_performance`, and `queue_performance`.

```
Zoom API --> JSON in memory --> CSVConverter --> S3 (.csv.gz) --> Snowflake MERGE
```

2. Multi-asset chain. One asset per stage of `json -> csv -> s3 -> table`. Used by everything else.

```
*_json --> *_csv --> *_s3 --> *_table
                                 (MERGE or COPY INTO)
```

3. Two-pass chain with parent IDs. The engagement and survey/event chains first pull a daily list of engagement IDs from the reports endpoint, then fan out to per-engagement endpoints in parallel.

```
engagement_reports_json --> engagement_reports_consolidated
                              |
                              +--> engagement_ids ----------> engagements_json --> engagements_csv --> engagements_s3 --> engagements_table
                              |                                  |
                              |                                  +-(rate-limit dep)--> survey_api_responses --> survey_csv (multi_asset)
                              |                                                                                  |        |
                              |                                                                                  +> surveys_s3 --> surveys_table
                              |                                                                                  +> survey_statuses_s3 --> survey_statuses_table
                              |
                              +--> voice_and_video_engagement_ids -(rate-limit dep on survey)--> engagement_events_json --> engagement_events_csv --> engagement_events_s3 --> engagement_events_table

engagement_reports_consolidated --> engagement_reports_csv --> engagement_reports_s3 --> engagement_reports_table
```

The `survey -> engagement_event` and `engagement -> survey` `deps=[...]` edges exist purely to prevent two parallel jobs from hammering the same rate-limited endpoint at once; they do not carry data.

The engagement transcript chain reads engagement IDs back out of Snowflake, downloads the transcript for each, and writes a separate table:

```
ZOOM.engagements (Snowflake) --> engagement_batches_for_transcripts --> engagement_transcript_urls --> engagement_transcripts_csv --> engagement_transcripts_s3 --> engagement_transcripts_table
```

The interaction chain runs Quality Management API pulls and produces an unredacted `ZOOM.interaction_details` Snowflake table. Redaction of interaction details is NO LONGER done here — it lives in the standalone PII-redaction pipeline (`sharkninja/pii_redaction` -> `DATA_LAKE.ZOOM_REDACTED.INTERACTION_DETAILS`), which reads this unredacted table as its source.

```
interactions_json --> interactions_csv --> interactions_s3 --> interactions_table
        |
        +--> interaction_details_json --> interaction_details_csv --> interaction_details_s3 --> interaction_details_table
```

The user chain is unpartitioned (current-state):

```
user_profiles_json --+--> user_profiles_csv --> user_profiles_s3 --> user_profiles_table
                     |
                     +--> user_ids --+--> user_queues_json --> user_queues_csv --> user_queues_s3 --> user_queues_table
                                     |
                                     +--> user_skills_json --> user_skills_csv --> user_skills_s3 --> user_skills_table
```

A run-status sensor (`zoom_recording_transcript_sensor`) kicks off `zoom_recording_transcript` when `zoom_recording` finishes successfully for a partition.

The recording and voice-call tables are post-processed with `remove_duplicate_recordings` / `remove_duplicate_voice_calls` SQL scripts (the voice-calls endpoint returns engagements that span two hours twice, and the recordings endpoint returns occasional duplicates).

---

## Snowflake Tables

All tables live in the `ZOOM` schema.

| Table | Partitioning | Load Mode |
|-------|--------------|-----------|
| `ZOOM.agent_performance` | Daily | MERGE |
| `ZOOM.agent_statuses` | Daily | COPY INTO |
| `ZOOM.business_hours` | Unpartitioned | COPY INTO (`_loaded_at` stamped) |
| `ZOOM.dispositions` | Unpartitioned | COPY INTO (`_loaded_at` stamped) |
| `ZOOM.engagement_events` | Daily | MERGE |
| `ZOOM.engagement_logs` | Daily | MERGE |
| `ZOOM.engagement_reports` | Daily | MERGE |
| `ZOOM.engagement_transcripts` | Daily | MERGE |
| `ZOOM.engagements` | Daily | MERGE |
| `ZOOM.flow_performance` | Daily | MERGE |
| `ZOOM.flows` | Unpartitioned | COPY INTO (`_loaded_at` stamped) |
| `ZOOM.interaction_details` | Daily | MERGE |
| `ZOOM.interactions` | Daily | MERGE |
| `ZOOM.journeys` | Daily | MERGE |
| `ZOOM.operation_logs` | Daily | MERGE |
| `ZOOM.outbound_dialer_performance` | Daily | MERGE |
| `ZOOM.queue_performance` | Daily | MERGE |
| `ZOOM.queues` | Unpartitioned | COPY INTO (`_loaded_at` stamped) |
| `ZOOM.recording_transcripts` | Daily | COPY INTO |
| `ZOOM.recordings` | Daily | COPY INTO (dedupe SQL after) |
| `ZOOM.survey_statuses` | Daily | MERGE |
| `ZOOM.surveys` | Daily | MERGE |
| `ZOOM.system_statuses` | Unpartitioned | COPY INTO (`_loaded_at` stamped) |
| `ZOOM.time_sheets` | Daily | COPY INTO |
| `ZOOM.user_profiles` | Unpartitioned | COPY INTO (`_loaded_at` stamped) |
| `ZOOM.user_queues` | Unpartitioned | COPY INTO (`_loaded_at` stamped) |
| `ZOOM.user_skills` | Unpartitioned | COPY INTO (`_loaded_at` stamped) |
| `ZOOM.variable_logs` | Daily | COPY INTO |
| `ZOOM.voice_calls` | Daily | COPY INTO (dedupe SQL after) |

PII-bearing fields are dropped at the CSV-conversion step for several tables (recording, voice_call, engagement_report, engagement_log, interaction). Interaction-detail PII redaction is handled downstream by the standalone PII-redaction pipeline, not here.

**Deprecated:** `ZOOM.interaction_details_redacted` (and its `_BATCH` sibling) was written by this job until GDPM-10044. It is no longer written by anything, so it is **frozen at its last daily load** while remaining queryable — the table object is left in place deliberately, so reverting this change resumes populating it. Read `DATA_LAKE.ZOOM_REDACTED.INTERACTION_DETAILS` instead, which the dbt `zoom_redacted` source and `stg_zoom__interaction_details` already point at. Dropping the frozen table and revoking its remaining `SELECT` grants is tracked separately; until that happens, anything still querying it silently gets stale data.

---

## Jobs and Schedules

| Job | Schedule (UTC) | Cron | Notes |
|-----|----------------|------|-------|
| `zoom_engagement_train` | 01:00 daily | `0 1 * * *` | Engagement reports + engagements + surveys + events |
| `zoom_time_sheet` | 02:00 daily | `0 2 * * *` | |
| `zoom_recording` | 02:10 daily | `10 2 * * *` | On success, sensor triggers `zoom_recording_transcript` |
| `zoom_agent_status` | 02:20 daily | `20 2 * * *` | |
| `zoom_voice_call` | 02:50 daily | `50 2 * * *` | |
| `zoom_engagement_transcript` | 03:00 daily | `0 3 * * *` | |
| `zoom_user_train` | 04:00 daily | `0 4 * * *` | Unpartitioned profiles/queues/skills |
| `zoom_variable_log` | 04:10 daily | `10 4 * * *` | |
| `zoom_queue` | 04:30 daily | `30 4 * * *` | Unpartitioned config snapshot. Runs after `user_train` so `queues` and `user_queues` land the same date |
| `zoom_flow` | 04:30 daily | `30 4 * * *` | Unpartitioned config snapshot |
| `zoom_disposition` | 04:30 daily | `30 4 * * *` | Unpartitioned config snapshot |
| `zoom_system_status` | 04:30 daily | `30 4 * * *` | Unpartitioned config snapshot |
| `zoom_business_hour` | 04:30 daily | `30 4 * * *` | Unpartitioned config snapshot |
| `zoom_engagement_train_farther_back` | 05:00 daily | `0 5 * * *` | Re-runs `engagement_train` for partition `today - 2 days` (engagements can stay open 26+ h then need 2 h API lag) |
| `zoom_agent_performance` | 06:05 daily | `5 6 * * *` | |
| `zoom_engagement_log` | 06:10 daily | `10 6 * * *` | |
| `zoom_flow_performance` | 06:15 daily | `15 6 * * *` | |
| `zoom_outbound_dialer_performance` | 06:20 daily | `20 6 * * *` | |
| `zoom_queue_performance` | 06:25 daily | `25 6 * * *` | |
| `zoom_journey` | 06:30 daily | `30 6 * * *` | |
| `zoom_operation_log` | 06:35 daily | `35 6 * * *` | Configuration/operation audit log |
| `zoom_engagement_transcript_farther_back` | 06:00 daily | `0 6 * * *` | Re-runs `engagement_transcript` for partition `today - 4 days` (engagements can stay open up to 3 days) |
| `zoom_interaction_train` | 07:00 daily | `0 7 * * *` | Quality Management interactions + details (unredacted; redaction is downstream in the PII-redaction pipeline) |
| `zoom_recording_transcript` | (sensor-driven) | n/a | Fires after `zoom_recording` succeeds, for the same partition |

Retry-policy jobs (`max_retries=1`, `delay=7200` seconds): `agent_performance`, `engagement_log`, `engagement_train`, `engagement_transcript`, `flow_performance`, `journey`, `interaction_train`, `operation_log`, `outbound_dialer_performance`, `queue_performance`, and all five contact-center configuration jobs. The 2-hour delay accommodates Zoom API transient rate-limit storms.

### Partitions and Backfill

Daily partitions with `start_date="2024-07-09"`. The `*_farther_back` schedules apply an offset to the partition key (2 days for engagements, 4 days for engagement transcripts) so that late-closing or late-published engagements are recaptured without changing the main daily job.

---

## Module Structure

```
sharkninja/zoom/
|-- __init__.py
|-- _constants.py        # Domain name, base URL, page-size enum, rate-limit enum, default retry policy
|-- _zoom_api.py         # Resource (OAuth), SerialClient, ParallelClient, ResultSetRequest, TimeRange
|-- definitions.py       # Wires assets, jobs, schedules, sensor
|-- zoom.md
|-- assets/
|   |-- __init__.py
|   |-- _common.py       # PipeRequest, pipe(), CSVConverter, define_data_set helpers
|   |-- agent_performance.py
|   |-- agent_status.py
|   |-- business_hour.py
|   |-- disposition.py
|   |-- engagement.py
|   |-- engagement_event.py
|   |-- engagement_log.py
|   |-- engagement_report.py
|   |-- engagement_transcript.py
|   |-- flow.py
|   |-- flow_performance.py
|   |-- interaction.py
|   |-- interaction_detail.py    # ingests unredacted interaction details (redaction is downstream)
|   |-- journey.py
|   |-- operation_log.py
|   |-- outbound_dialer_performance.py
|   |-- queue.py
|   |-- queue_performance.py
|   |-- recording.py
|   |-- recording_transcript.py
|   |-- survey.py
|   |-- system_status.py
|   |-- time_sheet.py
|   |-- user_profile.py
|   |-- user_queue.py
|   |-- user_skill.py
|   |-- variable_log.py
|   |-- voice_call.py
|-- sql/
|   |-- .sqlfluff
|   |-- create_table_*.sql       # One per Snowflake table
|   |-- remove_duplicate_recordings.sql
|   |-- remove_duplicate_voice_calls.sql
```

---

## API Details

### Authentication

OAuth Server-to-Server (`account_credentials` grant). The `Resource` (in `_zoom_api.py`) base64-encodes `client_id:client_secret`, posts to `https://zoom.us/oauth/token`, and stores the bearer token. Tokens expire after 1 hour; the resource auto-refreshes when 90% of that TTL has elapsed (checked via `time.monotonic()` on each `headers` access). The engagement-transcript download path additionally calls `Resource.refresh_token()` on a `401` response and retries once before failing.

### Pagination

Endpoints use `next_page_token`. `SerialClient.get_result_set` walks pages until the token is empty, summing returned records and comparing against `total_records`:

- If the API claims N records and the client receives 90%+ of N, a warning is logged but the run continues (Zoom occasionally returns one or two extra/missing records on the agent-status endpoint).
- If fewer than 90% are received, a `RuntimeError` is raised.
- Several endpoints have an undocumented 10,000-record cap per result set. If the API reports exactly 10,000 or 10,200 records, or if exactly that many are returned, a `RuntimeError` is raised so an engineer can subdivide the time range.

Page sizes are capped at 100 (`MaxPageSize.HEAVY`) for most endpoints and 300 (`MaxPageSize.MEDIUM`) for the user, recording, and operation-log endpoints. The `/qm/interactions` endpoint accepts only `page_size <= 100` despite documentation suggesting otherwise.

To circumvent the 10,000-record cap on daily pulls, `SerialClient.combine_smaller_result_sets` divides the day into 1-hour chunks (5-minute chunks for `variable_logs`) and concatenates the per-chunk results. Used by `agent_status`, `recording`, `voice_call`, `interaction`, and `variable_log`.

### Rate Limiting

The Zoom Contact Center API enforces per-second category limits documented at [Zoom API rate limits](https://developers.zoom.us/docs/api/rate-limits/#zoom-contact-center-apis). `RateLimit.MEDIUM` (20/sec) and `RateLimit.LIGHT` (40/sec) batch sizes are wired into `ParallelClient`.

Serial requests retry on any non-OK response: 30-second wait, up to 2 retries.

Parallel requests:

- Run `aiohttp` batches of `batch_size` (20 or 40) concurrently, then `time.sleep(1)` between batches.
- On `ClientConnectionError`, `ClientConnectorError`, `ClientPayloadError`, `ConnectionTimeoutError`, `ContentTypeError`, or `TryAgainError`, sleep a random 80-120 seconds before retrying. Randomization prevents two pipelines from synchronizing on the same rate-limit window.
- Up to 5 retries per batch; on the 6th failure the exception is re-raised.

`ParallelClient` also raises `TryAgainError` for any HTTP status of 500 or higher. The batch then retries as described above.

`TryAgainError` is raised for these Zoom error codes returned in the JSON body (independent of HTTP status):

| Code | Meaning |
|------|---------|
| 124 | "Invalid access token" (often spurious - same token works moments later) |
| 400 | "System error, please try again later" |
| 429 | Standard rate-limit |
| 4001 | "You have reached the maximum per-second rate limit for this API" |
| 160005 | "502" (literal text) |

Several `deps=[...]` edges in `definitions.py` exist purely to serialize concurrent jobs that would otherwise both pull from the engagement-detail endpoints (`engagements_json -> survey_api_responses`, `survey_api_responses -> engagement_events_json`). These are not data dependencies.

### Per-endpoint quirks

- `engagement_report`: results are pulled separately per channel (`voice`, `video`, `messaging`, `email`); engagements present in two channels (voice + video) are returned twice and consolidated by `engagement_reports_consolidated`. The partition `2026-03-18` skips the `messaging` channel due to a Zoom-side result-set overflow bug.
- `recording`: the response does not include `total_records`, so the page-count verification step is skipped for this endpoint only.
- `interaction` (Quality Management): duplicates are routinely returned and must be deduplicated by `interaction_info.interaction_id`; on `2025-08-11`, one returned record had a missing ID and was dropped.
- `interaction_detail` and `recording_transcript`: the download endpoints return `application/octet-stream` or `text/vtt` content (raw transcript text, not JSON); the parallel client recognizes these content types and wraps the body in `{"transcript": <text>}`.
- `agent_status`: the endpoint occasionally returns one or two records more or fewer than its declared `total_records`. The pipeline tolerates a 10% discrepancy via warning.
- `agent_performance`: Zoom's docs misspell `preview_duration` as `perview_duration` and `warm_conference_duration` as `warm_conference_duraton`; the API returns the correctly spelled fields and the pipeline relies on the correct spellings.
- `flow_performance`: Zoom's docs misspell `offered_to_queue_count` as `offerred_to_queue_count`; the API returns the correctly spelled form.
- `time_sheet`: deleted users surface without a `user_id` (the `display_name` contains the literal word `deleted`); these and records with `online_duration == 0` and `<= 7` total keys are dropped client-side.
- `engagement`: the API occasionally omits `start_time` for valid engagements; the pipeline raises rather than silently dropping.
- `outbound_dialer`: on `2025-08-05` Zoom returned duplicate engagements; the pipeline deduplicates by `engagement_id` primary key.
- `operation_log`: records are deduplicated on the `operation_log_id` primary key, and any record the endpoint returns without an `operation_log_id` is dropped. This endpoint also returns two days of data when the start and end times differ, so the request forces `start_end_equal=True`.

The shared `_deduplicate` helper (used by the single-asset pipelines that set a `primary_key`: `agent_performance`, `flow_performance`, `queue_performance`, `outbound_dialer_performance`, and `operation_log`) drops records that are missing any primary-key field before deduplicating on it.

## Incident Resolution

If a Zoom Dagster job run fails, create an [ITSD incident](https://sharkninja.atlassian.net/servicedesk/customer/portal/1/group/31/create/251). Share the ITSD incident with [Teresa James](mailto:TJames@sharkninja.com) and [Elin Rhodus](mailto:Elin.Rhodus@sharkninja.com). Teresa is SharkNinja's technical point of contact with Zoom (for CCaaS), and she is aware of how the business uses the Zoom data. Elin is aware of downstream dbt jobs that may need to be re-run after a re-execution of the Dagster job run succeeds.

Sometimes, re-executing a failed Zoom Dagster job run succeeds because the API no longer returns the problematic data.
If the run still fails, email [Hema Ravishankar](mailto:hema.ravishankar@zoom.us), a Zoom product manager.
Put Teresa's email address into the CC field.
In your email message, include the following details:
- the name of the Zoom endpoint
- affected engagement IDs or interaction IDs
- `x-zm-trackingid` HTTP response header

If Hema does not respond within 2 business days, ask Teresa to open a Zoom support case. Give Teresa the details above.

Refer to [Data source](#data-sources) for the endpoint. The Dagster code does not log the `x-zm-trackingid` header. To obtain that header and to isolate the problem, you may need to create a custom script. A Zoom API call requires a bearer token. Obtaining a bearer token is a multi-step process. Use the following Python script to encode the Zoom API credentials:
```python
import base64

encoded = base64.b64encode("<client ID>:<client secret>".encode()).decode()
print(encoded)
```
The client ID and secret are in the Dagster environment variables `ZOOM_CLIENT_ID` and `ZOOM_CLIENT_SECRET`, respectively. Use the following shell script to obtain a bearer token:
```shell
curl -X POST https://zoom.us/oauth/token \
  -d 'grant_type=account_credentials' \
  -d 'account_id=<account ID>' -H 'Host: zoom.us' \
  -H 'Authorization: Basic <encoded credentials>'
```

The account ID is in the Dagster environment variable `ZOOM_ACCOUNT_ID`. A bearer token is valid for an hour.

With a bearer token, you can retrieve data from the Zoom API. For example, below is a shell script that fetches details about voice calls:
Warning: The response body can contain customer personal data that the pipeline excludes.

Remove customer personal data before sharing output in an incident or support case.

```shell
curl -i --request GET \
  --url https://api.zoom.us/v2/contact_center/voice_calls \
  --header 'Authorization: Bearer <token>'
```