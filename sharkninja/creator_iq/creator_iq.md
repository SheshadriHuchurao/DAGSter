# CreatorIQ

Hourly pipeline that loads CreatorIQ campaign, creator, post and payment data into Snowflake.

---

## Overview

CreatorIQ is the influencer marketing platform. It holds campaigns, creators, posts and creator payments.

The pipeline only reads from CreatorIQ. It reads two CreatorIQ instances, each with its own API key:

| Instance | Key | Schema | Assets, job and S3 prefix start with |
|---|---|---|---|
| Main | `CREATORIQ_API_KEY` | `CREATOR_IQ` | `creator_iq` |
| EGC (employee generated content) | `CREATORIQ_EGC_API_KEY` | `CREATOR_IQ_EGC` | `creator_iq_egc` |

- Both instances have the same endpoints and record fields, so they use the same code.
- EGC reads 5 of the 9 tables. Its commissions are paid through payroll, so it does not read payables or payouts.
- No EGC campaign has a division or an advertiser, so EGC does not read the divisions or brands lookups either.
- The brands lookup decodes the campaign advertiser, not the campaign brand.

### Data Sources

| Table | API Platform | Endpoint | Description |
|---|---|---|---|
| `CAMPAIGNS` | apis.creatoriq.com | [`/crm/v1/api/campaigns`](https://apidocs.creatoriq.com/docs/ciq-api-documentation/399b2e75b2a3a-get-campaigns) | Campaign details, dates, status, division and brand |
| `CAMPAIGN_PUBLISHERS` | apis.creatoriq.com | [`/crm/v1/api/campaign/{id}/publishers`](https://apidocs.creatoriq.com/docs/ciq-api-documentation/29a9db1c3c89d-get-campaign-publishers) | Creators on a campaign, with status, agreed fees and payouts |
| `CAMPAIGN_PUBLISHER_PROFILES` | apis.creatoriq.com | [`/crm/v1/api/campaign/{id}/publishersList`](https://apidocs.creatoriq.com/docs/ciq-api-documentation/68502bffcb853-get-campaign-publishers-list) | Creator profiles on a campaign, with names, social handles and platform |
| `CAMPAIGN_ACTIVITY` | apis.creatoriq.com | [`/crm/v1/api/campaign/{id}/activity`](https://apidocs.creatoriq.com/docs/ciq-api-documentation/88ef4324275e5-get-campaign-activity) | Campaign posts, with post URL and metrics |
| `PAYABLES` | apis.creatoriq.com | [`/payments/v1/payables`](https://apidocs.creatoriq.com/docs/ciq-api-documentation/36e4168c3f092-list-payables) | Amounts owed to creators, with status |
| `PAYOUTS` | apis.creatoriq.com | [`/payments/v1/payouts`](https://apidocs.creatoriq.com/docs/ciq-api-documentation/3de0533bc2bd2-list-payouts) | Payments sent to creators |
| `TRANSACTIONS` | apis.creatoriq.com | [`/crm/v1/api/ecommerce/transactions`](https://apidocs.creatoriq.com/docs/ciq-api-documentation/8e6bc378c5014-get-transactions) | Affiliate sales with commission, at the latest status |
| `DIVISIONS` | apis.creatoriq.com | [`/crm/v1/api/divisions`](https://apidocs.creatoriq.com/docs/ciq-api-documentation/09316136717c3-get-divisions-list) | Lookup of division names (region, country and brand) |
| `BRANDS` | apis.creatoriq.com | [`/crm/v1/api/brands`](https://apidocs.creatoriq.com/docs/ciq-api-documentation/da507e133640a-list-custom-brands-advertisers) | Lookup of custom brand (advertiser) names |

---

## Architecture

Each instance has two assets for each of its tables. The first stores the API records in S3. The second loads them into Snowflake.

```mermaid
flowchart LR
    subgraph Land
        S3["creator_iq_TABLE_in_s3<br/>fetch from API, write JSON to S3"]
    end
    subgraph Load
        LOAD["creator_iq_load_TABLE_to_snowflake<br/>MERGE on the table key"]
    end
    S3 -- "Upload summary" --> LOAD --> SF[("Snowflake<br/>CREATOR_IQ.TABLE")]
```

```mermaid
flowchart LR
    CHAIN["1 asset chain<br/>Land then Load"] --> N["x 9 tables<br/>campaigns, campaign_publishers,<br/>campaign_publisher_profiles, campaign_activity,<br/>payables, payouts, transactions,<br/>divisions, brands"]
    N --> SF[("Snowflake<br/>schema CREATOR_IQ")]
    CHAIN --> E["x 5 tables for EGC<br/>campaigns, campaign_publishers,<br/>campaign_publisher_profiles,<br/>campaign_activity, transactions"]
    E --> SFE[("Snowflake<br/>schema CREATOR_IQ_EGC")]
```

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant API as CreatorIQ API
    participant S3 as S3
    participant SF as Snowflake
    DG->>API: GET pages, at most 4 requests a second
    API-->>DG: JSON records
    DG->>S3: write JSON files to a folder for the run
    DG->>SF: COPY the files into a temporary batch table
    DG->>SF: MERGE on the table key
    DG->>SF: flag rows missing from the pull as deleted
    SF-->>DG: rows inserted, updated and flagged
```

- Only a small summary passes from the first asset to the second.
- The summary holds the S3 folder, the record count and the campaigns that came back short.
- Each per-campaign table reads the full campaign list first. Then it reads each campaign.

---

## Snowflake Tables

| Table | One row is | Key | How it loads |
|---|---|---|---|
| `CREATOR_IQ.CAMPAIGNS` | a campaign | `campaign_id` | MERGE on `campaign_id` |
| `CREATOR_IQ.CAMPAIGN_PUBLISHERS` | a creator on a campaign | `campaign_id`, `publisher_id` | MERGE on `campaign_id`, `publisher_id` |
| `CREATOR_IQ.CAMPAIGN_PUBLISHER_PROFILES` | a creator profile on a campaign | `campaign_id`, `publisher_id` | MERGE on `campaign_id`, `publisher_id` |
| `CREATOR_IQ.CAMPAIGN_ACTIVITY` | a post in a campaign | `campaign_id`, `activity_id` | MERGE on `campaign_id`, `activity_id` |
| `CREATOR_IQ.PAYABLES` | an amount owed to a creator | `payable_id` | MERGE on `payable_id` |
| `CREATOR_IQ.PAYOUTS` | a payment sent to a creator | `payout_id` | MERGE on `payout_id` |
| `CREATOR_IQ.TRANSACTIONS` | an affiliate sale | `transaction_id` | MERGE on `transaction_id` |
| `CREATOR_IQ.DIVISIONS` | a division | `division_id` | MERGE on `division_id` |
| `CREATOR_IQ.BRANDS` | a custom brand | `brand_id` | MERGE on `brand_id` |

The database comes from `SNOWFLAKE_DATABASE`. The prod database is `DATA_LAKE`.

The EGC instance has 5 of these tables in the `CREATOR_IQ_EGC` schema.

They are campaigns, campaign publishers, campaign publisher profiles, campaign activity and transactions.

### Columns

- The key columns from the table above.
- `json_data` (VARIANT) holds the full API record.
- `_retrieved_at` is the time when the pipeline fetched the record.
- `_loaded_at` is the time when Snowflake last wrote the row.
- `_is_deleted` is true when the latest pull did not hold the row.

Each table keeps only the latest version of each row. Each run also keeps its raw JSON in S3, in its own folder `<run date>/<run id>/`.

### How a load works

1. Empty the temporary batch table, then COPY the S3 folder of the run into it.
2. Stop the run if the copied row count is not the same as the fetched row count.
3. Stop the run if any copied record has no key, because the flagging would then mark its real row deleted.
4. MERGE the batch into the table.
5. Flag the rows that are not in the pull as `_is_deleted`.

- The MERGE drops duplicate keys and keeps the copy read last.
- The MERGE drops records that have no key.
- The MERGE updates every matched row, so `_loaded_at` changes on every run.
- A row that comes back gets `_is_deleted = FALSE` again.
- The pipeline never removes a row.
- The flagging skips a campaign when its posts or creators came back short.

### Personal data

The pipeline removes creator contact fields before the data goes to S3:

- Email, phone and fax.
- Street, city, state and zip.
- Shipping, finance and legal guardian contacts.
- The `Description` bio, because it often holds an email address.

### Before using the data

- CreatorIQ updates post metrics every 8 to 9 hours for small campaigns.
- CreatorIQ updates post metrics every 56 hours for large campaigns.
- Campaign status is not kept up to date. Most campaigns show Active after the end date.
- Payables history starts on 2026-03-10.
- Five "Kyra Import" campaigns hold about 49k of the 55.7k campaign creator rows.
- Campaign 2629771 reports 13 posts but returns no posts.
- CreatorIQ has no campaign program field and no product field.
- Use the 8-digit `PublisherId` to join creators across the campaign tables and the payment tables.

---

## Jobs and Schedules

| Job | Assets (selection) | Schedule | Time | Schedule (UTC) | Cron |
|---|---|---|---|---|---|
| `creator_iq_ingest` | all 18 `creator_iq` assets | `creator_iq_hourly_schedule` | every hour, at minute 30 | every hour, at minute 30 | `30 * * * *` |
| `creator_iq_egc_ingest` | all 10 `creator_iq_egc` assets | `creator_iq_egc_hourly_schedule` | every hour, on the hour | every hour, on the hour | `0 * * * *` |

- Each schedule skips a tick when a run of its own job is still in progress.
- A main run takes about 21 minutes, so it ends before the next tick. An EGC run takes about 1 minute.
- The hourly dbt run that reads these tables starts near minute 10.
- The main run starts at minute 30 and the EGC run starts on the hour, so both end before the dbt run starts.
- The two jobs do not share a rate limit, because each instance has its own key.
- The job uses the in-process executor, so the steps run one at a time.

---

## Module Structure

```
sharkninja/creator_iq/
|-- _constants.py        # instances, tables, endpoints, page sizes, limits and schedule
|-- _api.py              # GET-only API client: paging, retries, rate limiter
|-- _snowflake.py        # fills in the SQL scripts for each table
|-- definitions.py       # a job and an hourly schedule for each instance, and Definitions
|-- assets/
|   |-- ingest.py        # upload asset and load asset for each table
|   |-- ingest_egc.py    # the same assets for the 5 tables the EGC instance reads
|-- sql/
|   |-- create_table.sql
|   |-- create_batch_table.sql
|   |-- truncate_batch.sql
|   |-- copy_into_batch.sql
|   |-- count_batch.sql
|   |-- merge_into_table.sql
|   |-- flag_deleted.sql
|-- creator_iq.md
```

---

## API Details

### Authentication

- Each request sends the API key in the `x-api-key` header. See [the CreatorIQ API key guide](https://apidocs.creatoriq.com/docs/ciq-api-documentation/05lf89tv60rvy-introduction-to-api-keys).
- The key gives write access to the whole CreatorIQ instance. The client sends only GET requests.
- Only the CreatorIQ admin can make a key. Each instance has one key at a time.

### Pagination

- The campaign endpoints use `page` and `size`. The pipeline asks for 100 campaigns, 1,000 creators or 500 posts in each page.
- `publishersList` returns 20 rows in each page when the request has no `size`.
- `publishersList` pages overlap unless the request sends `order=PublisherId`. This parameter is not in the API docs.
- `publishersList` returns `[]`, or since Nov 2026 `{"href": ...}`, for a campaign with no creators.
  The pipeline reads both as zero rows.
- A bare `{}` with no total is not that answer. That campaign is skipped as incomplete, so nothing is flagged deleted.
- The activity endpoint returns a 400 when a page asks for more than 500 posts.
- The transactions endpoint uses `Page` and `PageSize` with 1,000 rows in each page.
- The payment endpoints use a cursor. Each request sends the `EndCursor` from the page before it as `Cursor`.
- The divisions endpoint and the brands endpoint return all rows in one call.
- The creators endpoint puts each row under a number key. The campaign settings next to the rows go into `_CampaignContext` on each row.

### Rate limiting

- CreatorIQ allows 5 requests a second and 100,000 requests a day for each key.
- The pipeline sends at most 4 requests a second for each key, because other jobs can use the same key.
- The per-campaign tables use 4 threads that share the same limit.
- The client tries a request 5 times when it gets a connection error, a 429 or a 5xx.
- CreatorIQ answers a temporary server error with a 400 that says "Oops! Something went wrong". The client tries that 400 again.
- Any other 400, and any other 4xx, fails at once with the CreatorIQ message, because a second try cannot fix it.
- The client waits 2, 4, 8 and 16 seconds between tries. A `Retry-After` header sets the wait, for 60 seconds at most.
- Each retry log line shows the path, the status and the CreatorIQ message.
- Each upload step logs its API request count, also when the step fails. Retries count too.
- A successful upload step also stores the count as `api_requests` metadata.
- In Dec 2026 a main run sent about 2,850 requests (838 campaigns), so hourly runs use about 68,000 a day.
  An EGC run sends about 10.
- Hourly reaches 100,000 a day at about 1,230 campaigns. Before that, change `MAIN_SCHEDULE_CRON` to every 2 hours.

### When one campaign fails

- The per-campaign tables skip a campaign whose calls still fail. The log shows the campaign ID and the CreatorIQ message.
- The skipped campaign keeps the rows it already has, and the flagging skips it.
- A campaign that comes back short is logged with its counts, for example `returned 9700 of 9775`.
- The step fails when more than 10 campaigns fail in one run, because that points to a bad request.
- The step fails at once on a 401 or a 403.
- The tables that are read as one collection fail the step when any page fails.

### When the run fails

| Symptom | Meaning | Action |
|---|---|---|
| 401 or 403 | The API key is wrong or was replaced. | Ask the CreatorIQ admin for the current key. |
| 429 after 5 attempts | The key is over its rate limit. | Find the other job that uses the key, then run again. |
| 400 that is not "Oops" | The request is wrong, for example a page size above the limit. | Read the CreatorIQ message in the error and fix the request. |
| More than 10 campaigns failed | The same error hit many campaigns. | Read the message in the "Skipped campaign" lines, fix the cause, then run again. |
| Short collection | The API returned fewer records than it reports. | Run again. This table flags no rows as deleted. The other tables load as usual. |
| Copy count does not match | The S3 folder does not hold the files of this upload. | Run again. This table flags no rows as deleted. The other tables load as usual. |
| Record without a key | An API record has no key or a null key, so the API format changed. | Check the API response. This table is not changed. |
| Empty pull | The API returned no records for a table. | Check the API and the key, then run again. |
