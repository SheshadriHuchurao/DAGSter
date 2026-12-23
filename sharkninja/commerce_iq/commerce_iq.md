# commerce_iq

Copies Boomerang Commerce (CommerceIQ) tables into the data lake with Snowflake-to-Snowflake CTAS statements.

## Overview

The module has two assets. Each asset reads tables from a Boomerang Commerce Snowflake database. It writes a full copy to the `commerce_iq` schema.
Each run replaces the destination tables. The module does not use S3 or an HTTP API.

### Data Sources

| Asset | Source database | Source tables | Description |
|-------|-----------------|---------------|-------------|
| `boomerang_commerce` | `BOOMERANG_COMMERCE` | 7 | Sales, inventory health, revenue lost, and market share tables. |
| `boomerang_commerce_ca` | `BOOMERANG_COMMERCE_CA` | 2 | Canada market share tables. |

## Architecture

The two assets have no dependency on each other. Both use the `snowflake_us` resource.

```mermaid
flowchart LR
    subgraph Load["Load (CREATE OR REPLACE TABLE AS SELECT)"]
        BC["boomerang_commerce<br/>7 tables"]
        BCCA["boomerang_commerce_ca<br/>2 tables"]
    end
    SRC1[("BOOMERANG_COMMERCE")] --> BC
    SRC2[("BOOMERANG_COMMERCE_CA")] --> BCCA
    BC --> DST[("Snowflake<br/>commerce_iq schema")]
    BCCA --> DST
```

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant SRC as Boomerang Commerce share
    participant DST as Snowflake commerce_iq schema

    loop each table pair
        DG->>DST: CREATE OR REPLACE TABLE AS SELECT
        DST->>SRC: read all rows
        SRC-->>DST: rows
    end
    DST-->>DG: result of the last statement
```

## Snowflake Tables

Each table is a full replacement. There is no unique key and no incremental load.
The statements run on the `snowflake_us` connection. The source name is fully qualified. The destination name uses the `commerce_iq` schema.

| Destination table | Source table | Asset |
|-------------------|--------------|-------|
| `commerce_iq.FINAL_SNS_DATA` | `BOOMERANG_COMMERCE.ARAMUS.FINAL_SNS_DATA` | `boomerang_commerce` |
| `commerce_iq.V2_INVENTORY_HEALTH_MERGED` | `BOOMERANG_COMMERCE.BRANDS_BASE.V2_INVENTORY_HEALTH_MERGED` | `boomerang_commerce` |
| `commerce_iq.REVENUE_LOST_METRICS` | `BOOMERANG_COMMERCE.BRANDS_CUBES.REVENUE_LOST_METRICS` | `boomerang_commerce` |
| `commerce_iq.SALES_DASHBOARD_WIDGET_DATA` | `BOOMERANG_COMMERCE.BRANDS_CUBES.SALES_DASHBOARD_WIDGET_DATA` | `boomerang_commerce` |
| `commerce_iq.V2_CLIENT_WORKBENCH_FULL_CATALOGUE_LATEST_COMP_DATA` | `BOOMERANG_COMMERCE.BRANDS_CUBES.V2_CLIENT_WORKBENCH_FULL_CATALOGUE_LATEST_COMP_DATA` | `boomerang_commerce` |
| `commerce_iq.MS_ASIN_WEEKLY_COMBINED_SHARE_DATA` | `BOOMERANG_COMMERCE.MARKETSHARE_CUBES.MS_ASIN_WEEKLY_COMBINED_SHARE_DATA` | `boomerang_commerce` |
| `commerce_iq.MS_ESTIMATIONS_METADATA` | `BOOMERANG_COMMERCE.MARKETSHARE_CUBES.MS_ESTIMATIONS_METADATA` | `boomerang_commerce` |
| `commerce_iq.MS_ASIN_WEEKLY_COMBINED_SHARE_DATA_CA` | `BOOMERANG_COMMERCE_CA.MARKETSHARE_CUBES.MS_ASIN_WEEKLY_COMBINED_SHARE_DATA` | `boomerang_commerce_ca` |
| `commerce_iq.MS_ESTIMATIONS_METADATA_CA` | `BOOMERANG_COMMERCE_CA.MARKETSHARE_CUBES.MS_ESTIMATIONS_METADATA` | `boomerang_commerce_ca` |

## Jobs and Schedules

| Job | Assets (selection) | Schedule (UTC) | Cron |
|-----|--------------------|----------------|------|
| `commerce_iq_data_sync_job` | `boomerang_commerce`, `boomerang_commerce_ca` | Every 2 hours at minute 42 | `42 */2 * * *` |

The schedule is `commerce_iq_daily_update_schedule`. It runs 12 times each day. The word "daily" in the name is outdated.

## Module Structure

```
commerce_iq/
|-- __init__.py
|-- _constants.py          # Dagster group name
|-- definitions.py         # Assets, job, and schedule wiring
|-- assets/
|   |-- __init__.py
|   `-- data_lake_sync.py  # boomerang_commerce, boomerang_commerce_ca
|-- jobs/
|   `-- __init__.py        # commerce_iq_data_sync_job
`-- schedules/
    `-- __init__.py        # commerce_iq_daily_update_schedule
```
