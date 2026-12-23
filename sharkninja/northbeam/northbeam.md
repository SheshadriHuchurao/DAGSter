# Northbeam

Dagster pipeline that sends D2C United States orders from a Snowflake share to Northbeam through the `POST /orders` API.

---

## Overview

Northbeam is a marketing-attribution platform. It uses SharkNinja's direct-to-consumer orders to attribute revenue to ad spend.

This module is an **export**. Snowflake is the source and the Northbeam API is the destination. The module writes nothing to Snowflake.

One asset reads the orders that changed in the share after the last run. It shapes each order in SQL and posts the orders in batches.

The endpoint is an **upsert on `order_id`**. A resent order replaces the earlier copy. It does not make a duplicate.

### Data Sources

| Pipeline | Source | Source Object | Destination |
|----------|--------|---------------|-------------|
| D2C United States Orders | Snowflake share | `DATA_SHARE.NORTHBEAM_SHARE.D2C_UNITED_STATES_ORDERS` | `POST {NORTHBEAM_BASE_URL}/orders` |

The share holds about 6.39M orders, one row for each `order_id`. The export sends the 6.33M orders bought on or after `2023-06-01`.

Before June 2023 the share holds incomplete volume: 36 orders from January to April 2023, and a partial May.

### Share Conventions

A dbt model in the DBT repository builds the share. The columns follow these conventions:

| Column | Convention |
|--------|------------|
| `order_id` | Salesforce ids keep their leading zeros, for example `00103802826`. The Northbeam pixel sends them the same way. |
| `customer_id` | `SALESFORCE:<account id>` or `VERITAS:<customer number>`. A guest order without a number uses the email hash. |
| `customer_email` | The SHA-256 hash of the normalized billing email. |
| `time_of_purchase` | 23:59:59 New York time on the purchase date, in UTC. The Northbeam pixel event must come before this time. |
| `purchase_total` | Includes tax, shipping and fees. A cancelled order has `0`. |
| `products` | A refunded product that the order does not list, such as `SHIPPING`, is listed with a price of `0`. |
| `order_tags` | Order type and source. `CANCELLED` marks a cancellation. `REMOVED` marks an order that left the share. |
| `modified_at` | The time of the dbt run that last changed the order payload. |

A Veritas customer gets the `SALESFORCE:` id when its email matches one Salesforce account, and that account matches no other Veritas customer.

Two order tags mark the first order and the recurring orders of a subscription.

### Payload Corrections

The query in `sql/select_orders.sql` makes these changes so that Northbeam accepts the payload:

| Field | In the share | Sent to Northbeam | Why |
|-------|--------------|-------------------|-----|
| `customer_email` | SHA-256 digest | `hashed_customer_email` | The contract checks `customer_email` as an email address. |
| `customer_shipping_address.country_code` | ISO-3166 alpha-2 (`US`, `CA`) | alpha-3 (`USA`, `CAN`) | The contract requires alpha-3. |
| `order_tags` | Repeated values on about 25% of orders | `array_distinct(...)` | The contract requires unique items. |
| `products` | Repeated product ids | One entry for each id | A SKU shows once in Northbeam product analytics. |
| `refunds` | Repeated ids | One entry for each listed product | Northbeam rejects the full batch for one repeated or unlisted id. |
| `refunds[].refund_cost` | Present | `refund_amount` when absent | The contract requires it on each refund. |

The share lists each refunded product, so shipping refunds reach Northbeam. The query still drops a refund of a product that the order does not list.

The asset checks required fields, country codes and product ids before each POST. A failed check names the order, which a 400 response does not.

Northbeam's UAT validator accepted 5,496 orders from the change-feed query, with cancellations, subscription tags and the new customer ids.

It also accepted the 2,190 orders that refund shipping.

---

## Architecture

```mermaid
flowchart LR
    subgraph Source
        share["Snowflake share<br/>D2C_UNITED_STATES_ORDERS"]
    end
    subgraph Export
        sql["select_orders.sql<br/>orders changed since the watermark less 1 hour"]
        asset["d2c_united_states_orders"]
        guard["country-code and product-id checks"]
    end
    subgraph Destination
        api["POST /orders<br/>(upsert on order_id)"]
    end
    meta[("materialization metadata<br/>high_watermark")]

    meta -->|read| asset
    share --> sql --> asset --> guard --> api
    asset -->|write| meta
```

Data flow for one run:

```mermaid
sequenceDiagram
    participant Dagster
    participant Snowflake
    participant Northbeam

    Dagster->>Dagster: read high_watermark from the last materialization
    Dagster->>Snowflake: SELECT orders changed at or after the watermark less 1 hour
    Snowflake-->>Dagster: the whole result, written to a compressed temporary file
    Dagster->>Snowflake: close the connection
    Dagster->>Dagster: log the number of orders to send
    loop every 500 orders
        Dagster->>Dagster: read the next 500 rows from the temporary file
        Dagster->>Dagster: check required fields, country codes and product ids
        Dagster->>Northbeam: POST /orders
        alt 429, 500, 502, 503 or 504
            Northbeam-->>Dagster: retryable error
            Dagster->>Northbeam: retry after Retry-After, a backoff, or 60 s for a bare 429
        else any other status that is not 200
            Northbeam-->>Dagster: rejection
            Dagster->>Dagster: log the orders not sent, then fail the run and keep the watermark
        end
        Dagster->>Dagster: log the orders sent and remaining, at most once a minute
    end
    Dagster->>Dagster: log the totals and store the newest modified_at as high_watermark
```

Implementation notes:

1. `_snowflake.Client` runs `sql/select_orders.sql` through the shared `BaseClient`. Only constants, a parsed timestamp and an integer go into the SQL.
2. `BaseClient.stream_domain_query` writes the whole result to a compressed temporary file. Then it returns the rows in batches of 500.
3. A first run reads about 6.33M orders, so the rows never sit in memory in full. The run log shows the row count and the file size.
4. The Snowflake connection closes before the first POST, because a first run posts for hours. An idle Snowflake session expires after 4 hours.
5. Read straight from Snowflake, a large result failed with `HTTP 403: Forbidden`. The links to its parts expire about 6 hours after the query.
6. A timeout or a dropped connection is retried. A repeat is safe because `/orders` upserts on `order_id`.
7. Only `200` completes a batch. `429`, `500`, `502`, `503` and `504` are retried. Any other status fails the run at once, including a redirect.
8. The module stages nothing to S3. The payload holds addresses and email hashes, and the API is the record of what was sent.
9. The temporary file has no name on disk. The asset closes it when the run ends or fails.
10. The run log shows the orders sent and the orders that remain. See [Monitoring](#monitoring).
11. Credentials come from `dagster.EnvVar` at run time. A missing credential is reported by its name only.

---

## Jobs and Schedules

| Job | Schedule | Cron | Timezone | Notes |
|-----|----------|------|----------|-------|
| `northbeam_orders` | Every 3 hours | `0 */3 * * *` | America/New_York | Schedule `northbeam_orders_schedule`. It skips a tick while a run is in progress. |

The schedule follows `env_id.default_schedule_status`: STOPPED in DEV, RUNNING in STG and PROD.

The asset runs in the pool `northbeam_orders`. Set the limit of this pool to 1 on each deployment. Then a manual run waits for a scheduled run.

Northbeam's dashboard refreshes 4 times a day. Northbeam needs at least 8 sends a day.

### Change Feed

Each run sends the orders with a `modified_at` at or after the stored watermark less 1 hour. Then it stores the newest `modified_at` it sent.

The watermark is the `high_watermark` entry in the asset's materialization metadata. A failed run stores nothing.

The `destination` entry records the Northbeam host and a hash of the client ID.

A watermark for another destination does not apply, so that run sends all orders.

A dbt run sets `modified_at` when it starts, and commits later. The 1-hour overlap gets the rows of a run that commits after the export reads.

The watermark never moves back. A resent order is safe because Northbeam upserts on `order_id`.

If no order changes, each run sends the last hour of orders again.

### First Run

A run without a watermark sends all orders from `HISTORY_START_DATE`. That is about 6.33M orders and 4.9 GB of JSON.

The rate limit is 30 MB for each 60 seconds, so the first run takes at least 2.7 hours. The schedule skips its ticks until the run ends.

The run downloads the whole result before its first POST, so neither Snowflake's result links nor its session limit how long the run can post.

For a dry run, set `NORTHBEAM_BASE_URL` to the UAT host. UAT validates orders but does not use them for attribution.

After a dry run, the first production run still sends all orders. The stored watermark is for the UAT host.

Northbeam asks for a few sample orders before the backfill.

To send the 20 newest orders, launch the `northbeam_orders` job from its **Launchpad** with this run config:

```yaml
ops:
  d2c_united_states_orders:
    config:
      max_orders: 20
```

Do not use **Materialize** for the sample. Before the first full run, a run without this config sends all orders.

A `max_orders` value below 1 fails the run.

A sample run does not move the watermark. If no watermark exists yet, the next normal run still sends all orders.

To send all orders again, wipe the asset's materializations in the Dagster UI. The next run then has no watermark.

### Known Limitations

- The Orders API has no delete endpoint. The share changes a removed order to a cancellation with `0` amounts and the `CANCELLED` and `REMOVED` tags.
- A `400` fails the run, so the watermark does not move. Each later run fails on the same order until the payload changes.
- A Veritas customer without a one-to-one email match keeps a `VERITAS:` id. Northbeam counts that customer as new on a Salesforce order.

---

## Module Structure

```
sharkninja/northbeam/
|-- __init__.py
|-- _constants.py        # Source table, history start, schedule, watermark, batching, retry budget
|-- _snowflake.py        # Client that downloads the orders query and returns it in batches
|-- definitions.py       # Loads the asset, defines the job and the 3-hourly schedule
|-- northbeam.md         # This file
|-- assets/
|   |-- __init__.py
|   |-- orders.py        # Change feed from Snowflake to the Northbeam API
|-- sql/
|   |-- .sqlfluff
|   |-- select_orders.sql  # One JSON order object for each changed order
```

---

## API Details

Reference: [Upsert a list of orders](https://docs.northbeam.io/reference/post_orders-1).

### Hosts

| Environment | Base URL |
|-------------|----------|
| Production | `https://api.northbeam.io/v2` |
| UAT | `https://api-uat.northbeam.io/v2` |

Each deployment sets the host in `NORTHBEAM_BASE_URL`.

UAT validates orders but **excludes them from attribution**. Use UAT for a dev run and for a dry run of the backfill.

### Authentication

Three headers, all required:

| Header | Value |
|--------|-------|
| `Authorization` | Northbeam API key |
| `Data-Client-ID` | Northbeam client ID |
| `Content-Type` | `application/json` |

### Request Shape

The body is a JSON array of 1 or more unique orders. Each order requires these fields:

- `order_id` and `customer_id`
- `time_of_purchase`, in ISO-8601 format
- `currency`, as an ISO-4217 code
- `purchase_total`, `tax` and `shipping_cost`
- `products`. Each product requires `id`, `name`, `quantity` and `price`.

This module sends **500 orders per request**. The API limit is 1,000 orders.

The rate limit is **30 MB of request body per 60 seconds per API key**. `POST /v1/orders`, `POST /v2/orders` and `PATCH /v2/orders` share it.

### Responses and Retries

| Status | Meaning | Handling |
|--------|---------|----------|
| `200` | Orders upserted | Batch complete |
| `400` | Invalid input | Fails the run at once. The same payload cannot pass on a retry. |
| `401` | Unauthenticated | Fails immediately |
| `429` | Throttled | Retried after `Retry-After` when it is up to 300 seconds, as seconds or as an HTTP date. Otherwise retried after 60 seconds. |
| `500`, `502`, `503`, `504` | Server error | Retried with exponential backoff |
| Any other status, such as `204` or a redirect | Not an upsert | Fails the run at once. The export does not follow redirects. |

Each batch gets up to five attempts. The first wait is 2 seconds. Each later wait doubles, to a maximum of 60 seconds.

`Timeout`, `ConnectionError` and `ChunkedEncodingError` use the same five attempts.

Other `RequestException` errors, such as an invalid URL, fail the run at once. They fail the same way on every attempt.

### Monitoring

Northbeam shows API errors under **Settings > Data Diagnostics** within a few minutes.

The run log shows the progress of a send:

| When | Run log line |
|------|--------------|
| Before the first POST | `Found 6338614 orders to send in 12678 batches` |
| At most once a minute | `Sent 39000 of 6338614 orders (0.6%). 6299614 remaining, about 2:43:38 left` |
| After the last batch | `Upserted 6338614 orders in 12678 batches in 2:44:40` |
| When the run fails | A warning: `Stopped after 3200000 of 6338614 orders. 3138614 orders were not sent` |

The time left uses the average rate of the run so far. Waits for a `429` make it longer.

A failed run stores no watermark. The next run starts again from the last stored watermark.

Each materialization records `orders_sent`, `batches_sent`, `modified_after`, `orders_per_request`, `sample_run` and `destination`.

It also records `high_watermark` after a normal run sends orders. Later runs carry it forward.

A first sample run and an empty first run do not record it.
