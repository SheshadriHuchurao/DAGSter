# Meltwater

Daily pipeline pulling Meltwater media-monitoring data into the `MELTWATER` schema in Snowflake, for Share of Voice reporting.

---

## Overview

Meltwater watches news and social media. A **saved search** is a stored query for a brand, product or competitor. Every article or post matching one is a **mention**.

Each day the pipeline:

1. Saves the full list of saved searches, so we know what existed on any given day.
2. For a short list of tracked searches, pulls one day of mention counts per market.
3. For the same searches, pulls one day of engagement measures per market.
4. For the same searches, pulls the day's top topics, keyphrases, entities and tags, plus the platforms, publications and authors carrying the conversation.

Everything is stored in a `json_data` column, as the API returned it - with one exception. The three source breakdowns (`top_platforms`, `top_publications`, `top_influencers`) are unwrapped from the API's outer `result` object and get a `dimension` field added, so they read like the other breakdowns.

| Dataset | Endpoint | Gives |
|---|---|---|
| Saved searches | `GET /v3/searches` | Every search the token can see. One call, however many there are |
| Search analytics | `GET /v3/analytics/{searchId}` | One day of mention counts for one search in one market |
| Search engagement | `POST /v3/analytics/{searchId}/custom` | One day of engagement measures for one search in one market |
| Top breakdowns | `GET /v3/analytics/{searchId}/top_*` | Four endpoints - topics, keyphrases, entities, tags - one call each |
| Sources | `POST /v3/analytics/{searchId}/custom` | Three `top_terms` groupings - platform, publication, author - one call each |

One analytics call returns six things at once: mention count, hourly trend, top countries, top languages, sentiment, and how many different people posted.

Engagement takes four calls rather than one. The endpoint allows only 3 measures per call and there are 12, so the four responses are reassembled into a single record.

---

## Architecture

```
Saved-search path:
meltwater_searches
    -> meltwater_searches_file_s3
    -> meltwater_searches_snowflake
    -> DATA_LAKE.MELTWATER.SEARCHES

Analytics path:
meltwater_searches
    -> meltwater_analytics
    -> meltwater_analytics_file_s3
    -> meltwater_analytics_snowflake
    -> DATA_LAKE.MELTWATER.SEARCH_ANALYTICS

Engagement path:
meltwater_searches
    -> meltwater_engagement
    -> meltwater_engagement_file_s3
    -> meltwater_engagement_snowflake
    -> DATA_LAKE.MELTWATER.SEARCH_ENGAGEMENT

Top-breakdown path (runs after meltwater_engagement):
meltwater_searches
    -> meltwater_top_analytics
    -> meltwater_top_analytics_file_s3
    -> meltwater_top_analytics_snowflake
    -> DATA_LAKE.MELTWATER.SEARCH_TOP_ANALYTICS
```

```
GET /v3/searches
    -> S3: meltwater/searches/run timestamp/searches.json
    -> MELTWATER.SEARCHES_STAGE
    -> append into DATA_LAKE.MELTWATER.SEARCHES

The searches in ANALYTICS_SEARCH_IDS
    -> one GET /v3/analytics/{searchId} per search and market
    -> S3: meltwater/search_analytics/run timestamp/search_analytics.json
    -> MELTWATER.SEARCH_ANALYTICS_STAGE
    -> copy into temporary MELTWATER.SEARCH_ANALYTICS_LOAD_BUFFER
    -> merge into DATA_LAKE.MELTWATER.SEARCH_ANALYTICS

The same searches
    -> four POST /v3/analytics/{searchId}/custom calls per search and market
    -> S3: meltwater/search_engagement/run timestamp/search_engagement.json
    -> MELTWATER.SEARCH_ENGAGEMENT_STAGE
    -> copy into temporary MELTWATER.SEARCH_ENGAGEMENT_LOAD_BUFFER
    -> merge into DATA_LAKE.MELTWATER.SEARCH_ENGAGEMENT
```

---

## Snowflake Tables

| Table | One row is | How it loads |
|---|---|---|
| `MELTWATER.SEARCHES` | one saved search, as it looked on one run | append only |
| `MELTWATER.SEARCH_ANALYTICS` | one search, one market, one day | MERGE on `search_id`, `country_scope`, `report_date` |
| `MELTWATER.SEARCH_ENGAGEMENT` | one search, one market, one day | MERGE on the same three columns |
| `MELTWATER.SEARCH_TOP_ANALYTICS` | one search, one market, one day, **one analytic type** (seven of them) | MERGE on those four columns |

Columns:

- `SEARCHES` - `search_id`, `search_name`, `json_data`, `_retrieved_at`, `_loaded_at`
- `SEARCH_ANALYTICS` - the same plus `country_scope`, `report_date`
- `SEARCH_ENGAGEMENT` - the same columns as `SEARCH_ANALYTICS`
- `SEARCH_TOP_ANALYTICS` - the same plus `analytic_type`

`SEARCH_ANALYTICS` and `SEARCH_ENGAGEMENT` share a grain, so they join one-to-one on `search_id`, `country_scope` and `report_date`.

`SEARCH_TOP_ANALYTICS` holds seven breakdowns. Always filter on `analytic_type` - they share a table and their payloads differ.

| `analytic_type` | Comes from | The list inside `json_data` |
|---|---|---|
| `top_topics` | `GET /top_topics` | `topics` |
| `top_keyphrases` | `GET /top_keyphrases` | `keyphrases` |
| `top_entities` | `GET /top_entities` | `entities` |
| `top_tags` | `GET /top_tags` | `tags` |
| `top_platforms` | `top_terms` on `source` | `analysis` |
| `top_publications` | `top_terms` on `editorial_source_name` | `analysis` |
| `top_influencers` | `top_terms` on `author_handle` | `analysis` |

### Where each metric lives

Everything is `VARIANT`, so it is all JSON paths. The lists need `LATERAL FLATTEN`.

| Wanted | Table | Column or path |
|---|---|---|
| Volume | `SEARCH_ANALYTICS` | `json_data:volume.document_count` |
| Volume over time | `SEARCH_ANALYTICS` | `json_data:time_series`, or group the `report_date` column |
| Countries | `SEARCH_ANALYTICS` | `country_scope` column, or `json_data:top_countries` |
| Languages | `SEARCH_ANALYTICS` | `json_data:top_languages` |
| Search | `SEARCHES` | `search_id`, `search_name` |
| Sentiment | `SEARCH_ANALYTICS` | `json_data:sentiment.positive.document_count`, and `.negative`, `.neutral`, `.unknown` |
| Engagement | `SEARCH_ENGAGEMENT` | `json_data:analysis.engagement.sum`, and the other 11 measures |
| Topics | `SEARCH_TOP_ANALYTICS` | `analytic_type='top_topics'`, `json_data:topics` |
| Keyphrases | `SEARCH_TOP_ANALYTICS` | `analytic_type='top_keyphrases'`, `json_data:keyphrases` |
| Entities | `SEARCH_TOP_ANALYTICS` | `analytic_type='top_entities'`, `json_data:entities` |
| Tags | `SEARCH_TOP_ANALYTICS` | `analytic_type='top_tags'`, `json_data:tags` |
| Sources | `SEARCH_TOP_ANALYTICS` | `analytic_type IN ('top_platforms','top_publications','top_influencers')`, `json_data:analysis` |

Share of Voice is not stored - it is computed from `json_data:volume.document_count` across the five searches, holding `country_scope` and `report_date` fixed.

**`search_id` is not unique in `SEARCHES`.** The same search appears once per run, on purpose, so renames and deletions stay visible. Counting without allowing for it multiplies your answer by the number of days the pipeline has run.

```sql
SELECT * FROM MELTWATER.SEARCHES
QUALIFY ROW_NUMBER() OVER (PARTITION BY search_id ORDER BY _retrieved_at DESC) = 1;
```

The two partitioned tables have no such trap - re-running a day replaces that day's rows.

### The three dates

| Column | Answers |
|---|---|
| `report_date` | which day the numbers describe (the partition key) |
| `_retrieved_at` | when we asked Meltwater - use this to judge freshness |
| `_loaded_at` | when the row reached Snowflake |

Normally seconds apart. They separate when a load runs without a fresh pull, and on a backfill all three differ.

A MERGE overwrites both timestamps, so a re-run hides the earlier attempt in Snowflake. S3 still has it.

### Which searches we track

Listing searches costs one call however many come back, so `SEARCHES` is unfiltered.

Analytics costs a call per search per market. The account holds ~2,650 searches; pulling all of them would need ~13,000 calls against a 500 limit. So analytics reads an explicit list, `ANALYTICS_SEARCH_IDS`, in `_constants.py`.

Today: the beauty and wellness set - Shark as the anchor, plus CurrentBody, Dr Dennis Gross, Omnilux and Therabody. One category, so a share across the five means something without extra mapping.

Other sets available:

| Set | Searches | Calls/day | Note |
|---|---:|---:|---|
| `MCP_Product_*` | 72 | 361 | 19 SharkNinja products against 53 competitor products. Best grain for product-level share |
| `MCP_Brand_*` | 56 | 281 | Whole brands across unrelated categories. Needs a category mapping to mean anything |
| `MCP_Category_*` | 18 | 91 | Total category volume - a stronger denominator than share of tracked brands |

Searches carry no category field, so grouping is a downstream job.

---

## Jobs and Schedules

| Job | Schedule | Time | Cron |
|---|---|---|---|
| `meltwater_ingest` | `meltwater_daily_schedule` | 06:00 UTC daily | `0 6 * * *` |

One job, 12 assets, four chains. Every asset is daily-partitioned.

| Chain | Assets | Writes |
|---|---|---|
| Saved searches | `meltwater_searches` -> `_file_s3` -> `_snowflake` | `MELTWATER.SEARCHES` |
| Analytics | `meltwater_analytics` -> `_file_s3` -> `_snowflake` | `MELTWATER.SEARCH_ANALYTICS` |
| Engagement | `meltwater_engagement` -> `_file_s3` -> `_snowflake` | `MELTWATER.SEARCH_ENGAGEMENT` |
| Top breakdowns | `meltwater_top_analytics` -> `_file_s3` -> `_snowflake` | `MELTWATER.SEARCH_TOP_ANALYTICS` |

The chains run one after another, not together - see the API call budget below.

Each run does the newest day available. Missed days need a manual backfill.

Partitions are one UTC day each, starting `2026-08-01`. The partition key is also `report_date`, and the API window runs from that day at `00:00:00` to the next day at `00:00:00`, `tz=UTC`.

Manual backfills use the same path and cost the same calls again.

---

## How many API calls a run costs

| Endpoint | Calls | Total |
|---|---|---:|
| `GET /v3/searches` | 1 | 1 |
| `GET /v3/analytics/{searchId}` | 1 x 8 searches x 5 markets | 40 |
| `POST /v3/analytics/{searchId}/custom` | 4 x 8 searches x 5 markets | 160 |
| `GET /v3/analytics/{searchId}/top_*` | 4 x 8 searches x 3 markets | 96 |
| `POST /v3/analytics/{searchId}/custom` (top_terms) | 3 x 8 searches x 3 markets | 72 |
| **Total** | | **369** |

**8 searches:** set in `ANALYTICS_SEARCH_IDS` to match the CryoGlow Share of Voice report.

**Two market lists.** `ALL` is worldwide, and country is a filter on the request, so each market is its own call.

- `COUNTRY_SCOPES` - `ALL`, `US`, `GB`, `DE`, `FR`. Used by `SEARCH_ANALYTICS` and `SEARCH_ENGAGEMENT`, the tables that predate this change.
- `DETAIL_COUNTRY_SCOPES` - `ALL`, `US`, `GB`. Used by `SEARCH_TOP_ANALYTICS` alone, at 7 calls a market the most expensive chain.

DE and FR are left out of the detail list only: the tracked searches match English-language content only, so those markets returned 1 and 3 mentions while costing 70 calls a day in top analytics. The older tables keep them, so no history breaks. Add them to `DETAIL_COUNTRIES` once non-English searches exist.

**Why 4 calls:** engagement has 12 measures and the endpoint allows only 3 per call.

**Why 4 top_\* calls:** topics, keyphrases, entities and tags are four separate endpoints.

**Why 3 top_terms calls:** "sources" is three questions - which platform, which publication, which author - and `top_terms` groups on one dimension at a time.

**Ceiling: 10 searches.** At 46 calls per search, plus one discovery call, an eleventh would need 507.

**The chains run one after another, not together.** The API allows 100 calls a minute. Each chain spaces its calls 0.7 seconds apart, so it makes about 85 a minute. Two at once is 170 - too many. The wait costs nothing: the spacing sets the run time either way.

Limit is 500 a day.

---

## Before using the data

**Numbers grow after we capture them.** Meltwater keeps indexing for a while after the day ends, so a day pulled once is an undercount. Same search, re-asked later: 1 Aug 595 to 598, 2 Aug 583 to 590, 3 Aug 578 to 626 - the newest day moved 8%. Re-pulling recent days is safe, since a re-run replaces rather than duplicates.

**Every tracked search is English.** All end `_EN`, and filtering to English returns exactly the same as no filter. So the language split tells us nothing yet, and Germany and France read near zero. Non-English competitor sets do not exist in Meltwater yet.

**Markets do not add up to ALL.** Never mix scopes in one calculation.

**`GET /top_sources` only covers X.** It was measured: 980 of 5,413 documents, every entry a Twitter author. It is not used. Sources come from `top_terms` groupings on `source` (Tiktok, X, Instagram, Reddit, News), `editorial_source_name` (MSN.com, AOL, Tag24) and `author_handle`, each of which sees every document.

**Top-N lists are not complete.** They return only the leading entries, so their counts do not add up to `document_count`. Use them for ranking, not for totals. Always filter `SEARCH_TOP_ANALYTICS` on `analytic_type` - the seven share a table and their payloads differ.

**The size parameter is called `size`, not `limit`.** `limit` is silently ignored on `top_topics` and friends, which leaves tags and topics on their default of 10 while keyphrases and entities default to 100. This module asks for `size=100` on all four; topics returns however many exist. On the custom endpoint the same idea is spelled `limit`, takes 1-100, and this module asks for 50.

**Do not add likes and shares to get engagement.** `engagement` is already the total across every interaction type, and comes out larger than the parts you can see.

**Engagement is jumpy.** One viral post moves it hard - the same day read 142,118 then 373,986 a few hours later. Daily engagement share of voice will swing far more than mention share does.

**Share of Voice does not average.** For a week, add up the mentions then divide. Averaging seven daily percentages gives the wrong answer.

---

## Module Structure

```
sharkninja/meltwater/
|-- _api.py                 # What we ask Meltwater for and how the answers are shaped
|-- _client.py           # How the call is made: retries, rate limits, error parsing
|-- _constants.py           # Tables, endpoints, markets, tracked ids, limits, schedule
|-- _snowflake.py           # Runs this module's SQL
|-- definitions.py          # Assets, job, daily schedule
|-- meltwater.md
|-- assets/
|   |-- _upload.py          # Writes a JSON array straight to S3
|   |-- _common.py         # Shared credential, search list and run metadata
|   |-- analytics.py        # Mention counts: fetch, land, load
|   |-- engagement.py       # Engagement: fetch, land, load
|   |-- top_analytics.py    # Top topics/keyphrases/entities/tags and sources
|   |-- searches.py         # Saved searches: fetch, land, load
|-- partitions/__init__.py  # Daily UTC partitions
|-- sql/
    |-- copy_searches_into_table.sql
    |-- create_tables.sql
    |-- merge_analytics_into_table.sql
    |-- merge_engagement_into_table.sql
    |-- merge_top_analytics_into_table.sql
```

---

## API Details

### Authentication

A static token in an `apikey` header, read at runtime from an environment variable. Only the variable *name* appears in source.

There is no way to swap a username and password for a token - both the v3 and v4 specs contain no `password`, `oauth`, `bearer`, `login` or `grant_type`. `MELTWATER_EMAIL` and `MELTWATER_PASSWORD` cannot be used here.

An admin creates the token under Account > Meltwater API. It cannot be read back, and has no expiry. A revoked token returns `403`, which is not retried, so the run stops with Meltwater's own message.

### Pagination

No endpoint pages.

### Rate limits

Three limits apply at once. Checked live on 2026-07-30, because the published docs name different headers:

| Window | Limit | Headers |
|---|---|---|
| Day | 500 | `Ratelimit-Day-Limit`, `-Remaining`, `-Reset`, `-Cost` |
| Hour | 2,000 | `X-RateLimit-Limit-Hour`, `X-RateLimit-Remaining-Hour` |
| Minute | 100 | `Ratelimit-Minute-Limit`, `-Remaining`, `-Reset` |

`*-Reset` holds **seconds remaining**, not a Unix timestamp. Every call costs 1. `/v3/searches` reports only the minute window, so the daily counter first appears on an analytics response.

How the client protects the quota:

- Fails before starting if the planned run exceeds 500.
- Stops mid-run if `Ratelimit-Day-Remaining` cannot cover the rest.
- Retries up to 5 times on `429`, `500`, `502`, `503`, `504`.
- No `Retry-After` exists, so the wait comes from `Ratelimit-Minute-Reset`, then `-Day-Reset`, capped at 300 seconds.
- Waits at least 0.7 seconds between calls - about 86 a minute, inside the 100 limit.

The 0.7 second gap does not cover the hourly window by itself; the 500 daily cap does. Raising `MAX_DAILY_API_CALLS` above 2,000 would break that, and a unit test pins it.

### When the run fails

It stops loudly rather than loading part of a day, because a day missing some searches looks the same as a day where those searches had no mentions.

| Situation | What happens |
|---|---|
| Token variable unset or empty | Fails before any request |
| `ANALYTICS_SEARCH_IDS` empty | Fails; never falls back to every search |
| None of the listed ids visible | Fails; never merges an empty result |
| Planned calls exceed 500 | Fails before the first analytics call |
| Remaining quota cannot cover the rest | Stops mid-run, before anything is staged |
| `429` with zero quota left | Stops immediately |
| A row will not parse during `COPY` | The load fails |

### Endpoint quirks

- `/v3/searches` can omit the query text and sometimes `updated`, so the whole object is stored raw.
- `/v3/analytics/{searchId}` takes timestamps with no timezone offset plus a separate `tz`. We pin `tz=UTC` to avoid the 23 and 25-hour days daylight saving creates.
- `country` filters the request; `ALL` is not the sum of the markets.
- A listed id the token cannot see is logged and skipped. If **none** resolve, the run fails - merging zero rows would leave the day holding whatever it already had.
