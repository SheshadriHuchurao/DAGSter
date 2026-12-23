# Mercado Libre Vendor Performance

Dagster pipeline that loads the weekly Mercado Libre vendor performance report into the `meli_vendor_performance` schema in Snowflake.

Ticket: GDPM-11951.

---

## Overview

Mercado Libre México builds one report for each week, from Monday to Sunday. The report has three data sets. The data sets are the periods it covers, a summary of account metrics, and one row for each product.

One asset fetches a week of the report. It writes three compressed CSV files to S3. Three table assets, one for each data set, merge those files into Snowflake on the primary key.

In production, the tables are in the `DATA_LAKE` database (bronze layer). A branch deployment of a pull request uses `DATA_LAKE_TEST`. A dbt staging model builds the `RAW` database from the production tables.

This is a first version. The tables keep the data as Mercado Libre sends it. The team has not agreed on the final table layout or the data contract with the sales team.

### Data Sources

| Pipeline | API Platform | Endpoint | Description |
|----------|--------------|----------|-------------|
| Vendor performance | Mercado Libre API, site `MLM` | [`/fp/api-gateway/vendors/performance`](https://developers.mercadolibre.com.ar/en_us/vendor-performance-indicators) | Weekly vendor performance indicators |

---

## Architecture

```mermaid
flowchart LR
    subgraph Extract
        S3A["meli_vendor_performance_s3<br/>fetch report, write 3 CSV files"]
    end
    subgraph Load
        P["meli_periods_table<br/>MERGE on primary key"]
        M["meli_summary_metrics_table<br/>MERGE on primary key"]
        R["meli_products_table<br/>MERGE on primary key"]
    end
    S3A --> P --> T1[("periods")]
    S3A --> M --> T2[("summary_metrics")]
    S3A --> R --> T3[("products")]
```

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant API as Mercado Libre API
    participant S3 as S3 bucket
    participant SF as Snowflake

    DG->>API: request token, then report pages (rate-limited)
    API-->>DG: JSON pages
    DG->>S3: write one CSV file for each data set
    DG->>SF: create stage and table if absent
    DG->>SF: copy file to a batch table, then MERGE on primary key
    DG->>SF: drop the batch table
    DG->>DG: log the table and the rows inserted and updated
```

The table assets use a small subclass of `sharkninja.common.snowflake.Client`. The subclass creates the stage over the data team bucket.

The client creates each table from `sql/create_table_<data set>.sql` if the table is absent.

Each run copies its S3 file into its own batch table. Then it merges the batch on the primary key. The asset drops the batch table when the merge ends, also after an error.

After the merge, each table asset writes one log line. The line names the table and the rows merged, inserted and updated. The asset also saves these counts as metadata.

A run of a week that is already loaded updates the rows that exist. It inserts the rows that are new, such as a product that the report adds.

---

## Snowflake Tables

All tables are in the `meli_vendor_performance` schema.

| Table | Grain / primary key | Load mode |
|-------|---------------------|-----------|
| `periods` | `(site_id, vendor_id, week_start, period_id)` | Merge |
| `summary_metrics` | `(site_id, vendor_id, week_start, metric_name, period_id)` | Merge |
| `products` | `(site_id, vendor_id, week_start, sku)` | Merge |

Every row has these columns:

- `site_id`, `vendor_id`, `week_start` and `week_end`.
- `report_date`: the date of the request.
- `generated_at`: the time when Mercado Libre generated the report.
- `_loaded_at`: the time when the merge loaded the row.

Other columns:

- `summary_metrics` has `raw_value` (the text as sent), `numeric_value` (the parsed number) and `is_percent`.
- A `-` or a null is a missing value. Then `numeric_value` is null.
- `products` has sales in units for `t4w`, `wk1`, `wk` and `mtd`, and stock columns. There is no GMV by product.

A merge does not delete rows. If a later run of a week drops a product, its old row stays.

### Metrics in `summary_metrics`

GMV, YoY GMV, SI (units sold), YoY SI, ASP, YoY ASP, VISITS, CVR, STOCK_UNITS, STOCK_LC, DOH, AGING, OOS, DEADWOOD, FILL_RATE and LEAD_TIME. Each metric has the periods T4W, WK-1, WK, MTD and YTD.

### Known limits of the data

- The report has no currency field. The money columns use the local currency. We assume MXN. Mercado Libre has not confirmed it.
- DOH, OOS, FILL_RATE and LEAD_TIME do not match the units and the stock in the tests. Mercado Libre has not confirmed them.
- Do not use these four metrics until Mercado Libre confirms the definitions. LEAD_TIME was 0 in every test.
- Stock is a snapshot of one day. It repeats across periods. Do not add it across them.
- The year-over-year metrics were in the thousands of percent in the tests. The base of the previous year was small.
- The number of products changed between weeks in the tests (152 and 149). We do not know the reason.
- The sales team uses metrics that this report does not have, such as vendor margin by SKU. Get them from another source.

---

## Jobs and Schedules

| Job | Schedule | Cron | Time zone | Notes |
|-----|----------|------|-----------|-------|
| `meli_vendor_performance_weekly` | `meli_vendor_performance_weekly` | `0 6 * * 2` | `America/Mexico_City` | Runs the latest complete week on Tuesday at 06:00 |

The schedule runs everywhere except DEV. The Tuesday time is a proposal. Change it when you know when Mercado Libre generates the report.

### Partitions and Backfill

The partitions are weekly. Each partition takes its name from its Monday. The first partition is `2026-05-18`, the first week that the API returned in tests. The limit of the history is unknown.

```mermaid
flowchart LR
    SCH["schedule<br/>Tuesday 06:00 Mexico City"] --> W
    subgraph W["WeeklyPartitionsDefinition (1 key = 1 week)"]
        S3A["meli_vendor_performance_s3<br/>report of week W"] --> TBL["3 table assets<br/>MERGE week W"]
    end
    TBL --> SF[("Snowflake<br/>meli_vendor_performance")]
```

A backfill runs one partition in each run. Each run has its own batch table. Two runs of the same week at the same time write the same S3 files. Do not start them together, or they can mix two snapshots of the report.

```mermaid
sequenceDiagram
    participant U as User
    participant BF as Dagster backfill
    participant RUN as Run for week W
    participant API as Mercado Libre API

    U->>BF: select partitions
    BF->>RUN: launch one run for each week
    RUN->>API: request report of week W
    API-->>RUN: report
    RUN->>RUN: write CSV files, merge into tables
```

---

## API Details

### Authentication

The client uses OAuth 2 `client_credentials`. Every run requests a new token. When the API answers HTTP 401, the client requests a token again, once.

### Pagination

The report endpoint needs the parameters `date`, `limit` and `offset`. The client reads pages of 100 products. It raises an error if the API returns fewer products than the total.

The report is for the Monday-to-Sunday week before the week that contains `date`. The pipeline requests the Monday after the partition week. It raises an error if the week of the report is not the week it asked for.

### Rate Limiting and Retries

- The limit is 20 requests a minute. The client waits 3 seconds between requests.
- The client retries timeouts, dropped links and temporary statuses, up to 4 times.
- The client uses the `Retry-After` header when the API sends it.
- The error messages never repeat the body of an answer.

### Report Generation

While the API generates a report, it answers HTTP 202. The client waits 15 seconds and asks again, up to 30 times (about 7 minutes). Then it raises `ReportNotReadyError`. To change this wait, edit `POLL_SECONDS` and `MAX_POLLS` in `_constants.py`.

---

## Module Structure

```
sharkninja/meli_vendor_performance/
|-- __init__.py
|-- _api.py             # HTTP client: token, rate limit, retries, 202 wait, paging
|-- _constants.py
|-- _transform.py       # report -> rows of the three data sets
|-- definitions.py      # job and weekly schedule
|-- meli_vendor_performance.md
|-- assets/
|   |-- __init__.py
|   |-- vendor_performance.py
|-- sql/
|   |-- .sqlfluff
|   |-- create_table_periods.sql
|   |-- create_table_summary_metrics.sql
|   |-- create_table_products.sql
|   |-- drop_batch_table.sql
```
