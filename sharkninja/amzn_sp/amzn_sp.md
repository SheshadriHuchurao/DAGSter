# Amazon Selling Partner (amzn_sp)

Dagster pipelines for ingesting Amazon vendor analytics (sales, inventory, traffic, and ZIP-Code-level sales) from the Amazon Selling Partner API (SP-API) into the `amzn_sp` schema in Snowflake.

---

## Overview

This module pulls vendor retail analytics for multiple SharkNinja Amazon marketplace accounts and lands it in Snowflake. Seven pipelines cover three metric families (sales, inventory, traffic) at daily and hourly grains, plus a ZIP-Code-level daily sales pipeline. Each pipeline first fetches records from the SP-API, writes them as compressed CSV to S3, then merges the S3 partitions into a Snowflake table keyed on a per-report primary key (idempotent reruns).

Reports are pulled per marketplace account (17 accounts across the North America and Europe SP-API regions; Amazon groups the Middle East marketplaces such as Saudi Arabia and UAE under its EU region), and the daily sales, daily inventory, and ZIP pipelines additionally fetch each Amazon distributor view (manufacturing and sourcing). Daily traffic and all three hourly pipelines are not split by distributor view.

### Data Sources

| Pipeline | API | Report type / endpoint | Description |
|----------|-----|------------------------|-------------|
| `sales_by_asin_daily` | SP-API Reports v2021-06-30 | [`GET_VENDOR_SALES_REPORT`](https://developer-docs.amazon/sp-api/docs/report-type-values-analytics#vendor-sales-report) | Daily ASIN-level ordered/shipped units, revenue, and COGS |
| `sales_by_asin_hourly` | SP-API Reports v2021-06-30 | [`GET_VENDOR_REAL_TIME_SALES_REPORT`](https://developer-docs.amazon/sp-api/docs/report-type-values-analytics#rapid-retail-analytics-sales-report) | Hourly ASIN-level ordered units and revenue |
| `inventory_by_asin_daily` | SP-API Reports v2021-06-30 | [`GET_VENDOR_INVENTORY_REPORT`](https://developer-docs.amazon/sp-api/docs/report-type-values-analytics#vendor-inventory-report) | Daily ASIN-level inventory health, on-hand units/cost, fill rates |
| `inventory_by_asin_hourly` | SP-API Reports v2021-06-30 | [`GET_VENDOR_REAL_TIME_INVENTORY_REPORT`](https://developer-docs.amazon/sp-api/docs/report-type-values-analytics#rapid-retail-analytics-inventory-report) | Hourly ASIN-level highly-available inventory |
| `traffic_by_asin_daily` | SP-API Reports v2021-06-30 | [`GET_VENDOR_TRAFFIC_REPORT`](https://developer-docs.amazon/sp-api/docs/report-type-values-analytics#vendor-traffic-report) | Daily ASIN-level glance views |
| `traffic_by_asin_hourly` | SP-API Reports v2021-06-30 | [`GET_VENDOR_REAL_TIME_TRAFFIC_REPORT`](https://developer-docs.amazon/sp-api/docs/report-type-values-analytics#rapid-retail-analytics-traffic-report) | Hourly ASIN-level glance views |
| `sales_by_zip` | SP-API Data Kiosk | [`analytics_vendorAnalytics_2024_09_30`](https://developer-docs.amazon/sp-api/docs/data-kiosk-api) | Daily ASIN-and-ZIP-Code-level shipped units, revenue, and COGS |

The six ASIN-level pipelines go through the Reports API (create report, poll, download signed document). The `sales_by_zip` pipeline uses the Data Kiosk GraphQL API instead, because ZIP-Code granularity is only exposed there.

Report data is pulled on Dagster's schedule (there is no separate upstream file-drop cadence). Amazon's own availability SLAs drive how far behind "today" each schedule requests:

- Daily sales / inventory / traffic: refreshed data is available roughly 72 hours after the close of the period, so the daily schedules request the partition 48 hours before the scheduled time and retry if the report is not yet available.
- Hourly sales / inventory: reports can be requested about five minutes after the close of each hour.
- Hourly traffic: data is available approximately 65 to 115 minutes after the close of an hour, so the traffic-hourly schedule targets the partition 115 minutes back.

---

## Architecture

Every pipeline is a two-asset chain: an S3 asset that fetches from the SP-API and writes compressed CSV, and a Snowflake asset that merges those S3 partitions into a table. The Snowflake asset depends on the S3 asset.

```
                 amzn_sp pipeline (x7)

SP-API  --->  <pipeline>_s3        --->  <pipeline>_table
              (fetch + CSV -> S3)        (S3 stage -> MERGE)
```

The three daily pipelines fetch through the Reports API create/poll/download flow (sales and inventory loop once per distributor view; traffic fetches a single view):

```
create report --> poll get_report until DONE --> get_report_document
   --> download gzipped signed URL --> decompress + parse JSON
   --> per-date CSV --> upload to S3
```

If the report document reports "not yet available", the daily fetch sleeps 2 hours and retries, giving up after 48 hours of waiting. Transient API and download errors retry up to 3 times with a 30-second pause.

Hourly pipelines follow the same create/poll/download shape but bucket the returned records into hourly partition keys by their `startTime`, writing one CSV per hour partition.

`sales_by_zip` issues a Data Kiosk GraphQL query per distributor view, polls the query to completion, downloads the JSONL document, and flattens each line into ZIP-Code rows. If any distributor view is not yet available, the run wipes its accumulated records and stops so a single view is never partially loaded.

The Snowflake asset for every pipeline calls the shared merge helper: it creates the target table from the pipeline's `create_table_*.sql` (if absent), then `MERGE`s the S3 partitions into it on the table's primary key, so reruns are idempotent.

---

## Snowflake Tables

All tables live in the `amzn_sp` schema. Every table carries a `_loaded_at TIMESTAMP_TZ` ingest-time column and is loaded via `MERGE` (upsert) on its primary key.

| Table | Grain / Primary Key | Load Mode |
|-------|---------------------|-----------|
| `amzn_sp.sales_by_asin_daily` | `(date, account, distributor_view, asin)` | Merge |
| `amzn_sp.sales_by_asin_hourly` | `(account, asin, start_time)` | Merge |
| `amzn_sp.inventory_by_asin_daily` | `(date, account, distributor_view, asin)` | Merge |
| `amzn_sp.inventory_by_asin_hourly` | `(account, asin, start_time)` | Merge |
| `amzn_sp.traffic_by_asin_daily` | `(date, account, asin)` | Merge |
| `amzn_sp.traffic_by_asin_hourly` | `(account, asin, start_time)` | Merge |
| `amzn_sp.sales_by_zip` | `(date, account, distributor_view, asin, ship_to_zip_code)` | Merge |

Each table's column list is declared explicitly in `sql/create_table_<pipeline>.sql`. Rows are enriched with `region`, `country`, `marketplace_id`, and `account` before load; monetary columns carry a `currency_code`. Missing ZIP Codes in `sales_by_zip` are stored as the literal `missing` so the primary key stays complete.

---

## Jobs and Schedules

Job names are `amzn_sp_<pipeline>`; each job materializes that pipeline's two assets.

| Job | Schedule name | Schedule (UTC) | Cron | Notes |
|-----|---------------|----------------|------|-------|
| `amzn_sp_sales_by_asin_daily` | `amzn_sp_sales_daily` | 01:00 daily | `0 1 * * *` | Requests the partition 48h back, one run request per account |
| `amzn_sp_sales_by_asin_hourly` | `amzn_sp_sales_hourly` | :08 hourly | `8 * * * *` | Partitioned schedule; 8-min buffer past the top of the hour |
| `amzn_sp_inventory_by_asin_daily` | `amzn_sp_inventory_daily` | 00:05 daily | `5 0 * * *` | Requests the partition 48h back, one run request per account |
| `amzn_sp_inventory_by_asin_hourly` | `amzn_sp_inventory_hourly` | :07 hourly | `7 * * * *` | Partitioned schedule; 7-min buffer past the top of the hour |
| `amzn_sp_traffic_by_asin_daily` | `amzn_sp_traffic_daily` | 02:00 daily | `0 2 * * *` | Requests the partition 48h back, one run request per account |
| `amzn_sp_traffic_by_asin_hourly` | `amzn_sp_traffic_hourly` | :09 hourly | `9 * * * *` | Targets the hourly partition 115 min back per Amazon's traffic SLA |
| `amzn_sp_sales_by_zip` | `amzn_sp_sales_by_zip` | 03:00, 15:00 daily | `0 3,15 * * *` | Runs twice daily to catch up; picks the next unloaded date per account from Snowflake |

The hourly schedules are staggered by a minute or two (`:07`, `:08`, `:09`) to spread load. The daily schedules build per-account run requests and tag each run with `amzn_sp_daily_report_type` and `amzn_sp_daily_report_type_account`, which the Dagster deployment uses to impose per-report-type and per-account concurrency limits. The `sales_by_zip` schedule queries `select_next_date_per_account` in Snowflake (max loaded date + 1 day per account) to decide which partitions to request.

### Partitions and Backfill

- Daily pipelines (`sales_by_asin_daily`, `inventory_by_asin_daily`, `traffic_by_asin_daily`, `sales_by_zip`) use a `MultiPartitionsDefinition` of a `DailyPartitionsDefinition` (start `2022-06-01`) crossed with a `StaticPartitionsDefinition` of the account names. Backfill policy: multi-run, up to 15 partitions per run (Amazon's max daily report window is 15 days).
- Hourly pipelines (`sales_by_asin_hourly`, `inventory_by_asin_hourly`, `traffic_by_asin_hourly`) use an `HourlyPartitionsDefinition` (start `2025-06-01-00:00`). Backfill policy: multi-run, up to 168 partitions per run (7 days x 24 hours, Amazon's max real-time report window).
- Each job run is deliberately restricted to a single account; the S3 asset raises if a run mixes accounts.

---

## Module Structure

```
sharkninja/amzn_sp/
|-- __init__.py
|-- _account_info.py         # Marketplace accounts, regions, marketplace IDs
|-- _constants.py            # Domain name and shared partition-dimension keys
|-- _data_kiosk.py           # Data Kiosk GraphQL client (sales_by_zip)
|-- _reports_api.py          # Reports API v2021-06-30 client and report types
|-- _sp_api.py               # SP-API client factory, distributor views, statuses
|-- definitions.py           # Wires assets, jobs, and schedules
|-- amzn_sp.md
|-- assets/
|   |-- __init__.py
|   |-- _common.py                    # Shared fetch/convert/upload/merge helpers
|   |-- sales_by_asin_daily.py
|   |-- sales_by_asin_hourly.py
|   |-- inventory_by_asin_daily.py
|   |-- inventory_by_asin_hourly.py
|   |-- traffic_by_asin_daily.py
|   |-- traffic_by_asin_hourly.py
|   |-- sales_by_zip.py
|-- sql/
|   |-- create_table_sales_by_asin_daily.sql
|   |-- create_table_sales_by_asin_hourly.sql
|   |-- create_table_inventory_by_asin_daily.sql
|   |-- create_table_inventory_by_asin_hourly.sql
|   |-- create_table_traffic_by_asin_daily.sql
|   |-- create_table_traffic_by_asin_hourly.sql
|   |-- create_table_sales_by_zip.sql
|   |-- select_next_date_per_account.sql
```

---

## API Details

The module talks to two SP-API surfaces through the prebuilt SP-API Python SDK (`spapi`): the Reports API v2021-06-30 (six ASIN-level pipelines) and the Data Kiosk API (`sales_by_zip`).

### Authentication

An `spapi.SPAPIClient` is built per account. Credentials are keyed by the account's `app_id` and `refresh_token_id`, and the client is created against the account marketplace's SP-API region (`NA`, `EU`, or `FE`). SharkNinja uses two registered SP-API apps: one covering North America and the Middle East, one covering Europe.

### Report flow (Reports API)

1. `create_report` submits a report request (report type, marketplace ID, date range, and for daily reports the distributor view / selling program / report period). Returns a report ID.
2. `get_report` is polled every 30 seconds until the processing status is terminal (`DONE`, `CANCELLED`, or `FATAL`), yielding a report document ID.
3. `get_report_document` returns a short-lived signed URL; the document is downloaded, verified to be `GZIP`-compressed, decompressed, and parsed as JSON.

### Query flow (Data Kiosk)

`sales_by_zip` substitutes date range, distributor view, and currency code into a GraphQL query template, submits it via `create_query`, polls `get_query` until `DONE` (or `FATAL`, which returns an error document ID), then downloads the JSONL result document from the signed URL.

### Retries and availability

- Create-report, get-report, and get-document API calls each retry up to 3 times, sleeping 30 seconds between attempts, before raising.
- Signed-URL downloads retry on connection errors and read timeouts up to the same 3-attempt limit.
- Daily reports: if the document body says the data is not yet available, the fetch sleeps 2 hours and retries, giving up after 48 hours of cumulative waiting.
- Hourly reports: document retrieval retries up to 3 times on `DocumentRetrievalError`.
- Data Kiosk: a "not yet available" document raises `NotYetAvailableError`; for `sales_by_zip` this discards any partially-accumulated records for the run so a distributor view is never partially loaded.

### Rate limiting

The module does not implement explicit rate-limit backoff beyond the fixed 30-second retry pauses above; SP-API throttling surfaces as `ApiException` and is absorbed by the same retry loops.


## Incident Resolution

If an Amazon Dagster job run fails, create an [ITSD incident](https://sharkninja.atlassian.net/servicedesk/customer/portal/1/group/31/create/251). Share the ITSD incident with [Sean O'Brien](mailto:SOBrien@sharkninja.com) and [Colin Pelham](mailto:Colin.Pelham@sharkninja.com). Both are stakeholders.

The most common cause of Amazon job failures is delayed API data. These incidents occur every few months. They usually affect daily jobs.

Each daily job run attempts to fetch a day's data for a single Amazon account. If that data is not yet available, the Dagster job waits 2 hours before trying again. Dagster automatically terminates any job that has been running for 24 hours. Thus, if the expected data is not available for 24 hours, daily Amazon job runs start failing.

The daily Amazon jobs need a new design to handle recurring data delays. Until then, resolve extended delays manually.

For what it is worth, an Amazon support case can be opened and monitored at https://vendorcentral.amazon.co.uk/cu/case-lobby. (No Amazon team member ever responded on the last case.) When you open a new support case, select `API Integration` -> `API Services` as the issue type.

The Amazon Vendor Central credentials are in the [Dagster environment variables](https://sharkninja.dagster.cloud/prod/deployment/environment): `amazon_vendor_central_email` and `amazon_vendor_central_password`. You must have a multi-factor authentication (MFA) device configured for this website.

Once the Amazon API does start providing the delayed data, Dagster backfills must be kicked off. The daily Dagster jobs are partitioned by Amazon account and day. For a single backfill run, select *only one* Amazon account; you can select multiple days. The hourly Dagster jobs are only partitioned by hour; data for multiple hours can be collected in a single backfill run.

The Snowflake query below, with the hard-coded dates changes, can be used to check for gaps in the daily data:
```sql
SET start_date = '2026-11-02';

WITH accounts (account) AS (
  SELECT
      *
    FROM VALUES
      ('Belgium'),
      ('Canada'),
      ('Canada Beauty'),
      ('Canada DIL'),
      ('France'),
      ('Germany'),
      ('Italy'),
      ('Mexico'),
      ('Mexico DI'),
      ('Mexico PCA'),
      ('Netherlands'),
      ('Poland'),
      ('Saudi Arabia'),
      ('Spain'),
      ('Sweden'),
      ('UAE'),
      ('US'),
      ('United Kingdom')
),
time_series AS (
  SELECT
    DATEADD(
      day,
      SEQ4(),
      TO_DATE($start_date)
    ) AS date
  FROM TABLE(GENERATOR(ROWCOUNT => 10000))
  WHERE date < '2026-11-16'
),
base AS (
  SELECT
      accounts.account,
      time_series.date,
    FROM accounts
      CROSS JOIN time_series
),
inventory AS (
  SELECT
      account,
      date
    FROM raw.amazon_selling_partner.inventory_by_asin_daily
    WHERE date >= $start_date
    GROUP BY 1, 2
),
sales AS (
  SELECT
      account,
      date
    FROM raw.amazon_selling_partner.sales_by_asin_daily
    WHERE date >= $start_date
    GROUP BY 1, 2
),
traffic AS (
  SELECT
      account,
      date
    FROM raw.amazon_selling_partner.traffic_by_asin_daily
    WHERE date >= $start_date
    GROUP BY 1, 2
),
zip AS (
  SELECT
      account,
      date
    FROM raw.amazon_selling_partner.sales_by_zip
    WHERE date >= $start_date
    GROUP BY 1, 2
)
SELECT
    base.account,
    base.date,
    CASE
      WHEN inventory.date IS NULL
        THEN True
      ELSE
        False
    END AS inventory_missing,
    CASE
      WHEN sales.date IS NULL
        THEN True
      ELSE
        False
    END AS sales_missing,
    CASE
      WHEN traffic.date IS NULL
        THEN True
      ELSE
        False
    END AS traffic_missing,
    CASE
      WHEN zip.date IS NULL
        THEN True
      ELSE
        False
    END AS zip_missing
  FROM base
    LEFT JOIN inventory
      ON base.account = inventory.account
        AND base.date = inventory.date
    LEFT JOIN sales
      ON base.account = sales.account
        AND base.date = sales.date
    LEFT JOIN traffic
      ON base.account = traffic.account
        AND base.date = traffic.date
    LEFT JOIN zip
      ON base.account = zip.account
        AND base.date = zip.date
  WHERE inventory.date IS NULL
    OR sales.date IS NULL
    OR traffic.date IS NULL
    OR zip.date IS NULL
  ORDER BY
    base.account,
    base.date;
```

Similarly, the Snowflake query below, with the hard-coded timestamps changes, can be used to check for gaps in the hourly data:
```sql
SET the_start_time = '2026-11-06 00:00:00 -0600';

WITH accounts (account) AS (
  SELECT
      *
    FROM VALUES
      ('Belgium'),
      ('Canada'),
      ('Canada Beauty'),
      ('Canada DIL'),
      ('France'),
      ('Germany'),
      ('Italy'),
      ('Mexico'),
      ('Mexico DI'),
      ('Mexico PCA'),
      ('Netherlands'),
      ('Poland'),
      ('Saudi Arabia'),
      ('Spain'),
      ('Sweden'),
      ('UAE'),
      ('US'),
      ('United Kingdom')
),
time_series AS (
  SELECT
    DATEADD(
      hour,
      SEQ4(),
      TO_TIMESTAMP_TZ($the_start_time)
    ) AS time_stamp
  FROM TABLE(GENERATOR(ROWCOUNT => 10000))
  WHERE time_stamp < '2026-11-09 12:00:00 -0600'
),
base AS (
  SELECT
      accounts.account,
      time_series.time_stamp,
    FROM accounts
      CROSS JOIN time_series
),
inventory AS (
  SELECT
      account,
      start_time
    FROM raw.amazon_selling_partner.inventory_by_asin_hourly
    WHERE start_time >= $the_start_time
    GROUP BY 1, 2
),
sales AS (
  SELECT
      account,
      start_time
    FROM raw.amazon_selling_partner.sales_by_asin_hourly
    WHERE start_time >= $the_start_time
    GROUP BY 1, 2
),
traffic AS (
  SELECT
      account,
      start_time
    FROM raw.amazon_selling_partner.traffic_by_asin_hourly
    WHERE start_time >= $the_start_time
    GROUP BY 1, 2
)
SELECT
    base.account,
    base.time_stamp AS start_time,
    CASE
      WHEN inventory.start_time IS NULL
        THEN True
      ELSE
        False
    END AS inventory_missing,
    CASE
      WHEN sales.start_time IS NULL
        THEN True
      ELSE
        False
    END AS sales_missing,
    CASE
      WHEN traffic.start_time IS NULL
        THEN True
      ELSE
        False
    END AS traffic_missing
  FROM base
    LEFT JOIN inventory
      ON base.account = inventory.account
        AND base.time_stamp = inventory.start_time
    LEFT JOIN sales
      ON base.account = sales.account
        AND base.time_stamp = sales.start_time
    LEFT JOIN traffic
      ON base.account = traffic.account
        AND base.time_stamp = traffic.start_time
  WHERE inventory.start_time IS NULL
    OR sales.start_time IS NULL
    OR traffic.start_time IS NULL
  ORDER BY
    base.account,
    base.time_stamp;
```