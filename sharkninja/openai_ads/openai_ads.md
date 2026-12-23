# OpenAI Ads

Dagster pipeline that loads ad-level daily performance from the OpenAI Ads (ChatGPT ads) Insights API into the Snowflake `OPENAI_ADS` schema.

---

## Overview

Each SharkNinja market (UK, US, Canada, Mexico, France, Germany, and Poland) has its own OpenAI Ads account.

Each Ads API key gives access to one account only.

Each account has its own job, schedule, asset, and Snowflake table.

A run reads the ad-level daily insights of the account. It writes them to S3 as one gzipped JSON file.

A MERGE then loads the file into the table of the account as typed columns. The key is account, day, and ad.

The API credits each conversion to the day of the ad interaction. The numbers of a day can change during the full 30-day click attribution window.

So each run reads a trailing window again, not only the newest day. The MERGE updates those days in place.

### Data Sources

| Pipeline | API Platform | Endpoint | Description |
|----------|-------------|----------|-------------|
| Account check | `api.ads.openai.com` | [`GET /v1/ad_account`](https://developers.openai.com/ads/api-reference/ad-account) | The account the key is scoped to: its id keys the rows, its currency must match the market, its timezone sets the report dates |
| Ad insights | `api.ads.openai.com` | [`GET /v1/ad_account/insights`](https://developers.openai.com/ads/api-reference/insights) | Daily delivery, cost and conversion metrics per ad (`aggregation_level=ad`, `time_granularity=daily`) |

| Account | Timezone | Currency |
|---------|----------|----------|
| UK | Europe/London | GBP |
| US | America/New_York | USD |
| CA | America/New_York | CAD |
| MX | America/Mexico_City | MXN |
| FR | Europe/London | GBP |
| DE | Europe/Berlin | GBP |
| PL | Europe/Warsaw | USD |

The API reported these values on 2026-10-05 for UK, US, CA, and MX, and on 2026-12-01 for FR, DE, and PL.

FR and DE bill in GBP, and PL bills in USD, not in a local currency. Their money columns use these currencies.

The code does not keep account ids. Each row has the id that the API reports.

---

## Architecture

Each account has one asset, `openai_ads_ad_insights_daily_{uk,us,ca,mx,fr,de,pl}`, with the name of its table. The asset runs all three steps below.

The steps are not a chain of assets. A chain could mix the rows of two overlapping runs, for example a manual run during the scheduled run.

The cause is the IO manager. It keeps the output of an unpartitioned asset under one key that all runs share.

In one asset, a run loads only its own read.

```mermaid
flowchart LR
    subgraph ASSET["openai_ads_ad_insights_daily_ACCOUNT (one asset per account)"]
        FETCH["Extract<br/>check key, read watermark, fetch window"]
        S3["Land<br/>one gzipped JSON array per run"]
        MERGE["Load<br/>MERGE on account, day, ad"]
        FETCH --> S3 --> MERGE
    end

    MERGE --> SF[("Snowflake<br/>OPENAI_ADS.AD_INSIGHTS_DAILY_ACCOUNT")]
```

```mermaid
flowchart LR
    UKJ["job openai_ads_ad_insights_uk"] --> UKA["asset openai_ads_ad_insights_daily_uk"] --> UKT[("OPENAI_ADS.AD_INSIGHTS_DAILY_UK")]
    USJ["job openai_ads_ad_insights_us"] --> USA["asset openai_ads_ad_insights_daily_us"] --> UST[("OPENAI_ADS.AD_INSIGHTS_DAILY_US")]
    CAJ["job openai_ads_ad_insights_ca"] --> CAA["asset openai_ads_ad_insights_daily_ca"] --> CAT[("OPENAI_ADS.AD_INSIGHTS_DAILY_CA")]
    MXJ["job openai_ads_ad_insights_mx"] --> MXA["asset openai_ads_ad_insights_daily_mx"] --> MXT[("OPENAI_ADS.AD_INSIGHTS_DAILY_MX")]
    FRJ["job openai_ads_ad_insights_fr"] --> FRA["asset openai_ads_ad_insights_daily_fr"] --> FRT[("OPENAI_ADS.AD_INSIGHTS_DAILY_FR")]
    DEJ["job openai_ads_ad_insights_de"] --> DEA["asset openai_ads_ad_insights_daily_de"] --> DET[("OPENAI_ADS.AD_INSIGHTS_DAILY_DE")]
    PLJ["job openai_ads_ad_insights_pl"] --> PLA["asset openai_ads_ad_insights_daily_pl"] --> PLT[("OPENAI_ADS.AD_INSIGHTS_DAILY_PL")]
```

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant API as OpenAI Ads API
    participant SF as Snowflake OPENAI_ADS
    participant S3 as S3 openai_ads prefix

    DG->>API: GET ad_account
    API-->>DG: id, timezone, currency
    DG->>DG: fail unless currency matches the market
    DG->>SF: create schema, account table, file format if absent
    DG->>SF: ad accounts that have rows in the table
    DG->>DG: fail if the table holds another account
    DG->>SF: MAX report_date for the account
    DG->>DG: window from watermark, account-local yesterday
    loop until has_more is false
        DG->>API: GET ad_account insights, limit 2000, after cursor
        API-->>DG: page of ad-day rows
    end
    DG->>S3: put run-scoped ad_insights.json.gz
    DG->>SF: create or replace the account stage
    DG->>SF: count rows readable from the staged file
    DG->>DG: fail unless that equals rows staged
    DG->>SF: MERGE staged file on ad_account_id, report_date, ad_id
    SF-->>DG: rows inserted, rows updated
```

Each run, per account:

1. Calls `GET /v1/ad_account`. Fails if the account currency is not the market currency.
2. Reads the ad accounts that have rows in the account table. Fails if one of them is not the account of the key.
3. Reads the newest `report_date` already loaded for the account.
4. Computes the report window, ending on yesterday in the account's own timezone (see "Report window" below).
5. Walks every page of `GET /v1/ad_account/insights` for that window.
6. Writes the rows to S3 as one gzipped JSON array under a run-scoped path. Thus, a run cannot load the file of a different run.
7. Counts the rows Snowflake reads from the staged file. Fails if that count is not the staged count. A missing or wrong file causes an error.
8. MERGEs the staged file into the `OPENAI_ADS.AD_INSIGHTS_DAILY_<code>` table of the account. Each API field goes into a typed column.

The MERGE keeps the newest read:

- Each row has `_retrieved_at`, the time when its API read started.
- A matched row changes only if the new read started at or after its `_retrieved_at`.
- Thus, a retried or overlapping older run cannot undo newer conversions.

### Report window

| Situation | Window |
|-----------|--------|
| Nothing loaded yet for the account | Everything the API serves: up to 5 years back, but never before 2026-04-15 |
| Routine daily run | The last 35 days (30-day click attribution window plus 5 days of processing), ending yesterday |
| After an outage longer than 35 days | The 35 days up to the first missing day, plus every day after it to yesterday. Days still settling at the outage start load again |

The first load does not need a backfill job. When the table is empty, the next run reads the full history.

A request with conversion or sales metrics can cover at most 365 days. A longer window uses consecutive requests of 365 days or fewer.

---

## Snowflake Tables

All objects live in the `OPENAI_ADS` schema.

| Object | Purpose | Load Mode |
|--------|---------|-----------|
| `OPENAI_ADS.AD_INSIGHTS_DAILY_{UK,US,CA,MX,FR,DE,PL}` | One table per account, one row per ad per day | MERGE on `(ad_account_id, report_date, ad_id)` |
| `OPENAI_ADS.OPENAI_ADS_JSON_FORMAT` | JSON file format with `STRIP_OUTER_ARRAY = TRUE` for the staged files | Created if absent |
| `OPENAI_ADS.AD_INSIGHTS_{UK,US,CA,MX,FR,DE,PL}_STAGE` | External stage over each account's S3 prefix | Replaced each run |

Columns of every `AD_INSIGHTS_DAILY_<code>` table. Names are the API's flat field names, so the S3 files and the table read the same.

| Column | Type | Meaning |
|--------|------|---------|
| `ad_account_id` | `VARCHAR NOT NULL` | OpenAI Ads account id |
| `report_date` | `DATE NOT NULL` | Day in the account's own timezone (the API's `readable_time`) |
| `ad_id` | `VARCHAR NOT NULL` | Ad id |
| `ad_account_name` | `VARCHAR` | Account name |
| `campaign_id`, `campaign_name`, `campaign_status` | `VARCHAR` | The ad's campaign |
| `ad_group_id`, `ad_group_name`, `ad_group_status` | `VARCHAR` | The ad's ad group |
| `ad_name`, `ad_title`, `ad_status`, `ad_review_status` | `VARCHAR` | The ad itself |
| `impressions`, `clicks` | `NUMBER(38, 0)` | Delivery counts |
| `spend` | `NUMBER(38, 6)` | Spend in the account's currency |
| `ctr` | `NUMBER(38, 6)` | Click-through rate, as a fraction |
| `cpc`, `cpm`, `cpa` | `NUMBER(38, 6)` | Cost per click, per thousand impressions and per conversion, in the account's currency |
| `conversions` | `NUMBER(38, 0)` | Goal conversions: 30-day click plus 1-day view, by ad event time |
| `post_click_cvr` | `NUMBER(38, 6)` | Click-through conversions per click, as a fraction |
| `order_created_attributed_sales` | `NUMBER(38, 6)` | Attributed purchase value |
| `order_created_attributed_sales_currency` | `VARCHAR` | Currency of the sales value |
| `order_created_roas` | `NUMBER(38, 6)` | Attributed sales per unit of spend |
| `start_time`, `end_time` | `TIMESTAMP_TZ` | The day's bounds: local midnight to local midnight |
| `timezone` | `VARCHAR` | The account's IANA timezone |
| `_retrieved_at` | `TIMESTAMP_TZ NOT NULL` | The start time of the API read for the row. The MERGE keeps the read that started last |
| `_loaded_at` | `TIMESTAMP_TZ NOT NULL` | When the row was last merged |

Notes for downstream models:

- Money (`spend`, `cpc`, `cpm`, `cpa`, sales) is in the currency of the account, in major units.
- `order_created_attributed_sales_currency` gives that currency on every row.
- `ctr`, `post_click_cvr` and `order_created_roas` are ratios (`0.04` means 4%). A `NULL` metric means unavailable, not zero.
- The MERGE never deletes, so days beyond the API's five-year reach stay in the table.
- Each table has a row for every ad on every day in the loaded range. This includes all-zero ad-days (`impressions = 0`).
- When the API restates an ad-day to zero, the MERGE updates the row. The row does not keep stale metrics.
- Filter on `impressions > 0` for delivery-only analysis.

---

## Jobs and Schedules

| Job | Schedule (ET) | Schedule (UTC) | Cron | Timezone | Loads |
|-----|---------------|----------------|------|----------|-------|
| `openai_ads_ad_insights_uk` | Daily at 07:00 | 11:00 (EDT) / 12:00 (EST) | `0 7 * * *` | America/New_York | `OPENAI_ADS.AD_INSIGHTS_DAILY_UK` |
| `openai_ads_ad_insights_us` | Daily at 07:00 | 11:00 (EDT) / 12:00 (EST) | `0 7 * * *` | America/New_York | `OPENAI_ADS.AD_INSIGHTS_DAILY_US` |
| `openai_ads_ad_insights_ca` | Daily at 07:00 | 11:00 (EDT) / 12:00 (EST) | `0 7 * * *` | America/New_York | `OPENAI_ADS.AD_INSIGHTS_DAILY_CA` |
| `openai_ads_ad_insights_mx` | Daily at 07:00 | 11:00 (EDT) / 12:00 (EST) | `0 7 * * *` | America/New_York | `OPENAI_ADS.AD_INSIGHTS_DAILY_MX` |
| `openai_ads_ad_insights_fr` | Daily at 07:00 | 11:00 (EDT) / 12:00 (EST) | `0 7 * * *` | America/New_York | `OPENAI_ADS.AD_INSIGHTS_DAILY_FR` |
| `openai_ads_ad_insights_de` | Daily at 07:00 | 11:00 (EDT) / 12:00 (EST) | `0 7 * * *` | America/New_York | `OPENAI_ADS.AD_INSIGHTS_DAILY_DE` |
| `openai_ads_ad_insights_pl` | Daily at 07:00 | 11:00 (EDT) / 12:00 (EST) | `0 7 * * *` | America/New_York | `OPENAI_ADS.AD_INSIGHTS_DAILY_PL` |

Each job has its own schedule, `<job>_schedule`. Thus, each market runs, fails, and runs again independently.

07:00 in New York is after midnight in every account timezone. Thus, the previous local day is complete for every account.

The schedules use `env_id.default_schedule_status`: STOPPED in DEV, RUNNING in STG and PROD.

---

## Module Structure

```
sharkninja/openai_ads/
|-- __init__.py
|-- _api.py              # Retrying HTTP session, account lookup, paginated insights fetch
|-- _constants.py        # Accounts (key, stage, table, asset names), endpoints, report fields, attribution and window settings, schedule
|-- _snowflake.py        # BaseClient subclass running the domain SQL
|-- definitions.py       # One job and one schedule per account
|-- openai_ads.md
|-- assets/
|   |-- __init__.py
|   |-- ad_insights.py   # Per-account asset factory, its fetch, S3 and MERGE steps, and the report window
|-- sql/
|   |-- count_staged_rows.sql
|   |-- create_tables.sql
|   |-- merge_ad_insights.sql
|   |-- select_latest_report_date.sql
|   |-- select_loaded_ad_account_ids.sql
```

---

## API Details

### Authentication

- Bearer token in the `Authorization` header. Each key is an account-scoped Advertiser API key issued from the Settings tab of Ads Manager.
- There is one key for each account.
- Before it uses a key, the pipeline compares the account currency with the market currency.
- Thus, a currency change cannot reach models that convert spend.
- Markets can share a currency. FR, DE, and UK bill in GBP. PL and US bill in USD.
- Thus, the pipeline also reads the ad accounts that have rows in the market table. It fails if one of them is not the account of the key.
- The first load into an empty table cannot find a key for another market with the same currency. Check `ad_account_name` in the first run metadata.
- To move a market to a new ad account, first remove the rows of the old account from the market table.

### Report request

- `aggregation_level=ad`, `time_granularity=daily`, `includes[]=zero_impression_items`.
- One `date_range` time range with an inclusive `until`. The range has no `timezone`, so the dates use the timezone of the ad account.
- The request sets attribution explicitly, because OpenAI changed the API defaults before.
- Attribution: `attribution_window_days=30`, `view_through_attribution_window_days=1`, `attribution_time_basis=ad_event_time`.
- `INSIGHT_FIELDS` lists the requested fields. The response gives them as flat keys: `campaign.id` becomes `campaign_id`.

### Pagination

- Cursor based: `limit=2000` (the API maximum), then `after=<last_id>` while `has_more` is true.
- A page that reports more rows without a cursor, or with any cursor already seen in the read, fails the run instead of looping.

### Rate Limiting and Retries

- A `requests` session with urllib3 `Retry` retries a GET request up to 5 times. It does not retry other methods.
- It retries connection errors and HTTP 408, 429, 500, 502, 503, and 504.
- The backoff is exponential, with a factor of 2 seconds and a maximum of 60 seconds. The session obeys `Retry-After`.
- Other 4xx responses fail immediately, with the API's error body in the exception.

### Quirks

- Cloudflare is in front of the API. It rejected the default User-Agent of Python `urllib` with error 1010.
- The session sends an explicit `User-Agent`.
- With the `order_created` sales fields in the request, the API rejects any date before 2026-04-15 with HTTP 400.
- The error text is "Sales performance fields support account-local dates from 2026-04-15".
- The published docs do not give this limit. The report window starts on 2026-04-15 or later.
- Recent days are provisional. Impressions and clicks arrive within minutes. Spend arrives when it is final.
- Conversions come from daily processing. They can change during the attribution window. The 35-day re-read covers this.
- The row `id` returned by the API carries an opaque `plan=` suffix, so the MERGE keys on `(ad_account_id, report_date, ad_id)` rather than on `id`.
