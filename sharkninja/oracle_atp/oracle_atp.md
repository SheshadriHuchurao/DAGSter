# Oracle ATP

Dagster pipeline for incrementally extracting Oracle ATP (Autonomous Transaction Processing) tables and views into the `ORACLE_ATP` schema in Snowflake.

---

## Overview

This module connects to an Oracle ATP database with a wallet from S3. It reads the new and changed rows from eleven source relations: nine tables and two views. A last-update timestamp selects the rows. The module stages the rows as gzipped CSV in S3 and loads them into Snowflake.

Each source relation has its own job and schedule. A Dagster resource gives the relation name to the job at runtime, so one asset serves all relations. `COPY INTO` appends rows to the nine base tables. The two views have a primary key, and `MERGE` upserts their rows.

### Data Sources

| Pipeline | Source | Object | Description |
|----------|--------|--------|-------------|
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `XXSN_ALLOCATION_REDIRECTION_COLL_TBL` | Allocation redirection collection |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `XXSN_DS_ORDER_SHIP_DETAILS_TBL` | Drop-ship order shipment details |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `XXSN_DS_ORDER_DETAILS_TBL` | Drop-ship order details |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `XXSN_UI_STOCK_ADJ_TBL` | Inventory stock adjustments and subinventory transfers |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `XXSN_INV_SHIPMENT_UI_STG` | Warehouse shipment fulfillment staging |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `XXSN_UI_CUST_ALLOCATION_STG` | Customer allocation UI staging |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `XXSN_UI_EDI_945_HDR_TBL` | Shipment confirmation (EDI 945) and ASN (EDI 856) status and errors for each pick |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `XXSN_TRANSFER_ORDERS_UI_STG` | Transfer order shipment lines with pick number, status and error message |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `XXSN_INV_SHIPMENT_UI_ARCH` | Archived warehouse shipment lines, including lines removed from a pick |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `VW_FO_STATUS_COMBINED` (view) | Fulfillment order line-item shipping status (tracking, carrier, dispatch date, shipped quantity) |
| Oracle ATP tables | Oracle ATP database (wallet auth via S3) | `VW_FO_LINE_STATUS_COMBINED` (view) | Fulfillment order line-item ERP export status (SKU, order total, export flag) |

---

## Architecture

A single asset, `load_oracle_tables_into_snowflake`, performs the full extract -> stage -> load for one relation per run. The relation name comes from the `oracle_atp_table_name` resource, configured per job.

```
Oracle ATP table or view
   |
   |  incremental SELECT WHERE watermark >= MAX(watermark) in Snowflake
   v
pandas DataFrame
   |
   |  to_csv -> gzip (in memory)
   v
S3 (partitioned by hour)
   |
   |  CREATE TABLE (if not exists)
   |    base tables  -> COPY INTO   (append)
   |    views (PK)   -> MERGE       (upsert on primary key)
   v
Snowflake ORACLE_ATP.<relation>
```

Per run, the asset:

1. Connects to Oracle ATP by downloading and unzipping the environment-specific wallet from S3, then opens an `oracledb` connection.
2. Ensures the Snowflake target table exists (creates it from the declared schema if missing).
3. Reads the high-water mark, `MAX(<watermark column>)`, from the Snowflake table. The list below gives the column for each relation.
4. Runs an incremental `SELECT * ... WHERE <watermark column> >= <high-water mark>` against Oracle.
5. If no rows are returned, logs a warning and exits without writing.
6. Compresses the rows to a gzipped CSV and uploads to S3 under the run's hourly partition.
7. Loads the Snowflake table from the staged file: `MERGE` (upsert on primary key) for the two views, `COPY INTO` (append) for the six base tables.

The incremental watermark column varies by relation:

- `XXSN_INV_SHIPMENT_UI_STG` and `XXSN_ALLOCATION_REDIRECTION_COLL_TBL` use a `LAST_UPDATED_DATE` (DATE) column and a date-string high-water mark.
- `VW_FO_LINE_STATUS_COMBINED` uses `UPDATE_DATE` (TIMESTAMP_NTZ) with a full timestamp high-water mark.
- `XXSN_UI_EDI_945_HDR_TBL` and `XXSN_TRANSFER_ORDERS_UI_STG` use `LAST_UPDATED_DATE` with a full timestamp high-water mark.
- `XXSN_INV_SHIPMENT_UI_ARCH` uses `ARCH_DATE` with a full timestamp high-water mark. Oracle archives a row after its last update.
- If the Snowflake table is empty, the run starts eight months back.
- The three tables with a timestamp watermark start at `2000-01-01` instead, so their first load takes the full history.
- All other relations use `LAST_UPDATE_DATE` (TIMESTAMP_NTZ) with a full timestamp high-water mark.

---

## Snowflake Tables

All tables live in the `ORACLE_ATP` schema and are loaded incrementally. Base tables are appended via `COPY INTO`; the two views carry a primary key and are upserted via `MERGE`.

| Table | Increment Column | Load Mode | Description |
|-------|------------------|-----------|-------------|
| `ORACLE_ATP.XXSN_ALLOCATION_REDIRECTION_COLL_TBL` | `LAST_UPDATED_DATE` (DATE) | COPY INTO (append) | Allocation redirection collection |
| `ORACLE_ATP.XXSN_DS_ORDER_SHIP_DETAILS_TBL` | `LAST_UPDATE_DATE` (TIMESTAMP_NTZ) | COPY INTO (append) | Drop-ship order shipment details |
| `ORACLE_ATP.XXSN_DS_ORDER_DETAILS_TBL` | `LAST_UPDATE_DATE` (TIMESTAMP_NTZ) | COPY INTO (append) | Drop-ship order details |
| `ORACLE_ATP.XXSN_UI_STOCK_ADJ_TBL` | `LAST_UPDATE_DATE` (TIMESTAMP_NTZ) | COPY INTO (append) | Inventory stock adjustments and subinventory transfers |
| `ORACLE_ATP.XXSN_INV_SHIPMENT_UI_STG` | `LAST_UPDATED_DATE` (DATE) | COPY INTO (append) | Warehouse shipment fulfillment staging |
| `ORACLE_ATP.XXSN_UI_CUST_ALLOCATION_STG` | `LAST_UPDATE_DATE` (TIMESTAMP_NTZ) | COPY INTO (append) | Customer allocation UI staging |
| `ORACLE_ATP.XXSN_UI_EDI_945_HDR_TBL` | `LAST_UPDATED_DATE` (TIMESTAMP_NTZ) | COPY INTO (append) | EDI 945 and ASN status for each pick. Oracle has one row per `REVIEW_HDR_ID`. |
| `ORACLE_ATP.XXSN_TRANSFER_ORDERS_UI_STG` | `LAST_UPDATED_DATE` (TIMESTAMP_NTZ) | COPY INTO (append) | Transfer order shipment lines. Oracle has one row per `DELIVERY_DETAIL_ID`. |
| `ORACLE_ATP.XXSN_INV_SHIPMENT_UI_ARCH` | `ARCH_DATE` (TIMESTAMP_NTZ) | COPY INTO (append) | Archived warehouse shipment lines. The table has no unique key. |
| `ORACLE_ATP.VW_FO_STATUS_COMBINED` | `LAST_UPDATE_DATE` (TIMESTAMP_NTZ) | MERGE (upsert) | Fulfillment order line-item shipping status (tracking, carrier, dispatch date, shipped quantity); PK `FULFILLMENT_ORDER_LINE_ITEM_ID` |
| `ORACLE_ATP.VW_FO_LINE_STATUS_COMBINED` | `UPDATE_DATE` (TIMESTAMP_NTZ) | MERGE (upsert) | Fulfillment order line-item ERP export status (SKU, order total, export flag); PK `FULFILLMENTORDERITEMID__C` |

Schema details:

- Each relation's column definitions live in `sql/create_table_<relation>.sql` and are created on first run if the table does not exist.
- Base tables carry two ingest metadata columns: `_LOADED_AT` (`TIMESTAMP_TZ`) and `_FILE_NAME` (`VARCHAR(44)`).
- The two view-backed tables carry `_LOADED_AT` (`TIMESTAMP_TZ`) and a single-column primary key, which the `MERGE` upserts against: `VW_FO_STATUS_COMBINED` keys on `FULFILLMENT_ORDER_LINE_ITEM_ID`, while `VW_FO_LINE_STATUS_COMBINED` keys on `FULFILLMENTORDERITEMID__C`.
- The three tables with a timestamp watermark keep all Oracle values:
  - Oracle `DATE` loads as `TIMESTAMP_NTZ`, so the time of day stays.
  - Oracle `NUMBER` without a scale loads as `NUMBER(38, 10)`, so decimals stay.
  - Text loads as `VARCHAR` without a length, so a wider Oracle column does not stop the load.
- The `COPY INTO` fills columns by position. Each DDL must list the Oracle columns in Oracle order, then `_LOADED_AT` and `_FILE_NAME`.

### Before using the data

- Each run appends every row changed since the high-water mark. A row that changes again loads again.
- The `>=` filter loads the rows at the high-water mark again on the next run.
- A row with a NULL high-water mark column does not load. The three new tables had no such rows when they were added.
- To get the current state of a row, keep the latest `_LOADED_AT` for each key:

```sql
SELECT *
FROM oracle_atp.xxsn_ui_edi_945_hdr_tbl
QUALIFY ROW_NUMBER() OVER (PARTITION BY review_hdr_id ORDER BY _loaded_at DESC) = 1;

SELECT *
FROM oracle_atp.xxsn_transfer_orders_ui_stg
QUALIFY ROW_NUMBER() OVER (PARTITION BY delivery_detail_id ORDER BY _loaded_at DESC) = 1;
```

- Oracle deletes `XXSN_INV_SHIPMENT_UI_ARCH` rows after about 90 days. Snowflake keeps every row that it loads.
- `XXSN_INV_SHIPMENT_UI_ARCH` has no unique key. One delivery detail can have more than one archived pick.
- To remove repeat loads from `XXSN_INV_SHIPMENT_UI_ARCH`, use `DISTINCT` on all columns except `_LOADED_AT` and `_FILE_NAME`:

```sql
SELECT DISTINCT * EXCLUDE (_loaded_at, _file_name)
FROM oracle_atp.xxsn_inv_shipment_ui_arch;
```

- Oracle also holds identical copies of some archived rows. `DISTINCT` removes those too.

---

## Jobs and Schedules

One job and one schedule are generated per source relation. Each job pins the `oracle_atp_table_name` resource to its relation.

- Each schedule fires at minute 5 of every hour and loads the last complete hourly partition.
- A tick skips while a run of the same job is in progress. So a long first load does not start a second full load.

| Job | Schedule (UTC) | Cron | Notes |
|-----|---------------|------|-------|
| `oracle_atp_load_xxsn_allocation_redirection_coll_tbl` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_xxsn_ds_order_ship_details_tbl` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_xxsn_ds_order_details_tbl` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_xxsn_ui_stock_adj_tbl` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_xxsn_inv_shipment_ui_stg` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_xxsn_ui_cust_allocation_stg` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_xxsn_ui_edi_945_hdr_tbl` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_xxsn_transfer_orders_ui_stg` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_xxsn_inv_shipment_ui_arch` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_vw_fo_status_combined` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |
| `oracle_atp_load_vw_fo_line_status_combined` | :05 hourly | `5 * * * *` | Schedule `..._hourly` |

Each schedule's default status is taken from `env_id.default_schedule_status` (falling back to `RUNNING`), so behavior differs by environment.

### Partitions and Backfill

The asset uses an `HourlyPartitionsDefinition` starting `2025-02-01 00:00 UTC` with `minute_offset=1`, so each partition begins at minute 1 of the hour (e.g., `00:01`, `01:01`). Backfills can target a range of hourly partitions; because each load is keyed on the Snowflake high-water mark rather than the partition window, reprocessing a partition re-pulls everything newer than the current Snowflake max for that table.

---

## Module Structure

```
sharkninja/oracle_atp/
|-- __init__.py
|-- _constants.py                       # Schema, table list, partitions def
|-- definitions.py                      # Per-table jobs, schedules, resources
|-- oracle_atp.md
|-- assets/
|   |-- __init__.py
|   |-- oracle_atp_to_snowflake.py      # Extract -> S3 -> Snowflake asset
|-- resources/
|   |-- oracle_atp_table.py             # Injects the per-job table name
|-- sql/
|   |-- create_table_vw_fo_line_status_combined.sql
|   |-- create_table_vw_fo_status_combined.sql
|   |-- create_table_xxsn_allocation_redirection_coll_tbl.sql
|   |-- create_table_xxsn_ds_order_details_tbl.sql
|   |-- create_table_xxsn_ds_order_ship_details_tbl.sql
|   |-- create_table_xxsn_inv_shipment_ui_arch.sql
|   |-- create_table_xxsn_inv_shipment_ui_stg.sql
|   |-- create_table_xxsn_transfer_orders_ui_stg.sql
|   |-- create_table_xxsn_ui_cust_allocation_stg.sql
|   |-- create_table_xxsn_ui_edi_945_hdr_tbl.sql
|   |-- create_table_xxsn_ui_stock_adj_tbl.sql
```

The Oracle connection itself (wallet download from S3, `oracledb.connect`) lives in the shared `sharkninja/common/oracle_atp.py` `OracleATPResource`, wired into this module's `definitions.py`.
