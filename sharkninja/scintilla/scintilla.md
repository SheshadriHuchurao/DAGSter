# Scintilla (Walmart Cloud Feeds)

Dagster pipeline that loads Walmart Cloud Feeds tables through S3 into Snowflake. The US feed loads `SCINTILLA`. The CA feed loads `SCINTILLA_CA`. The MX feed loads `SCINTILLA_MX`.

---

## Overview

Walmart shares Cloud Feeds data through Delta Sharing, an open sharing protocol.

A table query returns the table version and a list of Parquet files. The pipeline copies those files to S3 (Amazon Simple Storage Service).

It then loads them into Snowflake.

Each table has two assets. The first asset copies the files to S3. The second asset loads them into one Snowflake table.

The module has three feeds, one for each Walmart country share. Each feed has its own profile, schema, S3 prefix, jobs and schedule.

| Feed | Snowflake schema | S3 prefix | Share prefix | Name prefix | Tables | Assets |
|------|------------------|-----------|--------------|-------------|--------|--------|
| US (`US_FEED`) | `SCINTILLA` | `scintilla/` | `us_` | None | 23 | 46 |
| CA (`CA_FEED`) | `SCINTILLA_CA` | `scintilla_ca/` | `ca_` | `ca_` | 18 | 36 |
| MX (`MX_FEED`) | `SCINTILLA_MX` | `scintilla_mx/` | `mx_` | `mx_` | 17 | 34 |

The US names did not change when the CA feed arrived. CA and MX asset and job names start with `ca_` or `mx_` after the domain name.

Full-replace tables load the whole snapshot on each run. Incremental tables load only the partition values that changed since the last load.

dbt reads the Snowflake tables and stages them into the RAW database. The union of the US, CA and MX tables happens in dbt.

### Data Sources

The paths start at the sharing server in the profile that Walmart issued. The client gets the share and the schema from the server at run time.

The CA share currently has 45 tables. The same endpoints serve both feeds.

| Pipeline | API Platform | Endpoint | Description |
|----------|-------------|----------|-------------|
| Token | Walmart identity service | Token endpoint in the profile | OAuth client credentials grant that returns a bearer token |
| Locate | Walmart Cloud Feeds | [`GET /shares`](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md#list-shares) | The one share that the profile can read |
| Locate | Walmart Cloud Feeds | [`GET /shares/{share}/schemas`](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md#list-schemas-in-a-share) | The one schema in that share |
| Table load | Walmart Cloud Feeds | [`POST /shares/{share}/schemas/{schema}/tables/{table}/query`](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md#read-data-from-a-table) | Current table version and its Parquet files |
| Changes | Walmart Cloud Feeds | Same `query` path, with `startingVersion` and `endingVersion` | Files added or removed in a version range |
| File download | Pre-signed file store | Pre-signed URL in each `file` action | Parquet file bytes, with no bearer token |

### Source File Cadence

These facts come from Walmart's release notes, from test queries, and from runs in October 2026.

- The Walmart documentation gives a refresh target of 3:00 PM Central Time on weekdays and 11:30 PM Central Time on weekends.
- In December 2026, Walmart wrote the previous day's files at approximately 06:30-08:00 Central Time (04:30-06:00 Pacific).
- The sales and inventory tables keep a rolling 3-year window of dates.
- Dates older than 3 years leave the share.
- `dc_alignment` uses a full-replace load because `algn_eff_dt` is not a Delta partition column.
- Walmart re-sends older `omni_sales` dates. One update in October 2026 included dates from 22 April 2026, about 6 months earlier.
- The incremental load reloads each changed date that is still in the share.
- Walmart rewrites all 156 `upc_sales` weeks each Monday.
- Walmart plans to retire `item_dim` and `prod_dim` in 2026. `omni_item_dim` holds their columns, so the load does not include them.
- On 28 October 2026, Walmart changed the `ecom_invt` and both eCommerce in-stock tables to one row for each `wm_item_nbr`.
- Walmart rewrote their full history in the new layout, so no file has the old columns.
- Walmart restated `store_invt` data from 1 June 2025 onward. Walmart completed the restatement on 8 October 2026.
- The check on 22 October 2026 measured a change history of about 31 days.
- A `startingVersion` older than the change history returns HTTP 400.

#### CA share differences

- The CA tables also partition by `op_cmpny_cd`.
- The CA share has no `ecom_invt`, `ecom_instock_pct`, `fc_ecom_instock_pct`, `digital_transactability`, `upc_custom_attr` or `oos_root_cause`.
- `omni_sales` and `store_sales` have `avg_unit_rtl_amt` in CA. The US tables have `aur`.
- `store_sales` has `uom_qty` in CA. The US table has `qty`. The two columns are not the same measure.
- `omni_sales` has `prod_mrgn` in CA. The US table has `prod_margin`.
- `store_invt` in CA has no `ty_` prefix on its column names.
- The `upc_attr` hierarchy numbers are strings in CA.
- `mtr.trans_type_cd` is an integer in CA. It is a long in the US share.
- The CA live share has no deletion vectors (checked on 17 November 2026).

#### MX share differences

- The MX share has 44 tables. It lacks the same 6 US tables as the CA share. It also lacks `import_dc_algn`.
- The MX `store_sales` table has `visit_local_dt` and no `bus_dt`. It partitions by `visit_local_dt`.
- `store_sales` has `avg_unit_rtl_amt` and `uom_qty` in MX, the same as in CA.
- `omni_sales` in MX has the US column names `aur`, `prod_margin` and `catlg_item_id`.
- `store_invt` in MX has no `ty_` prefix on its column names, the same as in CA. It has no `vendor_nbr` or `vendor_nm`.
- `upc_attr` in MX has a different hierarchy (`tribe`, `squad`, `mega_squad`). Three hierarchy numbers are strings.
- The MX calendar uses Spanish names. Its fiscal months follow the calendar year. Its week numbers match the US.
- Amounts are in MXN. Many MX store numbers also exist in the US (3,228 of 4,372).
- The MX live share has no deletion vectors (checked on 20 November 2026).
- A dev load on 23 November 2026 matched Walmart's row counts for all 17 tables.

---

## Architecture

The same two-asset chain repeats for each table of each feed. The US feed has 23 tables in `SHARED_TABLES`, so 46 assets. The CA feed has 18 tables in `CA_SHARED_TABLES`, so 36 assets. The MX feed has 17 tables in `MX_SHARED_TABLES`, so 34 assets. The module defines 116 assets. The diagrams show one chain.

Each asset has the tag `feed=us`, `feed=ca` or `feed=mx`. CA asset names are `scintilla_ca_<table>_files_s3` and `scintilla_ca_<table>_snowflake`. MX names use `scintilla_mx_`.

```mermaid
flowchart LR
    subgraph Extract_and_land["Extract and land"]
        FILES["scintilla_TABLE_files_s3<br/>(CA: scintilla_ca_TABLE_files_s3, MX: scintilla_mx_TABLE_files_s3)<br/>query, select files, download, prepare, upload"]
    end
    subgraph Load_stage["Load"]
        LOAD["scintilla_TABLE_snowflake<br/>DELETE rows, then COPY in one transaction"]
        CHECK{{"check: columns_match_walmart"}}
    end

    FILES --> LOAD --> SF[("Snowflake<br/>SCINTILLA.TABLE<br/>(CA: SCINTILLA_CA.TABLE, MX: SCINTILLA_MX.TABLE)")]
    LOAD -.-> CHECK
```

```mermaid
flowchart LR
    UNIT["1 asset chain<br/>files_s3 to snowflake"]
    UNIT --> US["US feed: x 23 tables<br/>8 full replace, 15 incremental"]
    UNIT --> CA["CA feed: x 18 tables<br/>8 full replace, 10 incremental"]
    US --> SFUS[("Snowflake<br/>one table per entry in SCINTILLA")]
    UNIT --> MX["MX feed: x 17 tables<br/>7 full replace, 10 incremental"]
    CA --> SFCA[("Snowflake<br/>one table per entry in SCINTILLA_CA")]
    MX --> SFMX[("Snowflake<br/>one table per entry in SCINTILLA_MX")]
```

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant ID as Walmart identity service
    participant API as Walmart sharing server
    participant OBJ as Pre-signed file store
    participant S3 as S3 staging bucket
    participant SF as Snowflake feed schema

    DG->>ID: request a bearer token
    DG->>API: locate the share and schema
    DG->>DG: stop if the share name lacks the feed share prefix
    DG->>API: query the table (current version and files)
    opt incremental table, no full reload
        DG->>SF: read the last loaded table version
        opt Walmart has a newer version
            DG->>API: query changes from the last version to the snapshot
            API-->>DG: changed partition values
        end
    end
    loop each selected file, 8 at a time
        DG->>OBJ: GET pre-signed URL (no bearer token)
        DG->>S3: upload the prepared file to the run folder
    end
    DG->>SF: create the table and add new columns
    alt no changed values
        DG->>SF: record the version in LOADED_VERSIONS
    else changed values or a full table
        DG->>SF: create the stage
        DG->>SF: BEGIN, then DELETE the staged values
        DG->>SF: check the recorded version
        DG->>SF: COPY the staged files
        DG->>SF: record the version
        DG->>SF: COMMIT if all files loaded, else ROLLBACK
    end
```

### Feed safety

- The S3 asset stops if the profile share name does not start with the share prefix of its feed. Nothing reaches S3 then.
- This check catches a profile for the wrong country.
- The Snowflake client takes one feed. It refuses a table from another feed.
- Each feed has its own versions table: `SCINTILLA.LOADED_VERSIONS`, `SCINTILLA_CA.LOADED_VERSIONS` and `SCINTILLA_MX.LOADED_VERSIONS`.
- The feeds use separate schemas. The replace DELETE and the versions table do not filter by country.

### File selection

- A full-replace table stages every file of the current version.
- An incremental table asks Walmart for the partition values that changed since the last loaded version.
- The load stages only the files for those values.
- Each load records its version in the versions table of its feed, also when no rows change.
- An incremental table with no recorded version stages every file. A full reload does the same.
- That load deletes all rows from the oldest value in the share onward.
- A run of `upc_sales` stages only the latest 8 weeks. Older weeks stay until the monthly full reload replaces them.
- An incremental table keeps a value that leaves the share at the old end. The load deletes only the values that it stages.
- A changed value with no files left, at or after the oldest kept value, is a deletion. The load deletes its rows.
- A file with no value in the replace column stops the load. No DELETE can match its rows.
- A replace value outside letters, digits, `_ . : -` and space stops the load. Snowflake reads backslashes in SQL strings as escapes.

### File preparation

- The run adds each partition column that a file lacks. For example, `calendar_dim` files lack `geo_region_cd`.
- The run removes change rows. Walmart marks them with the `_change_type` and `__is_cdc` columns.
- The run drops both columns after it removes the change rows.

### Load notes

- Each staging attempt writes to a new S3 folder, named with the run id and a random part. A retry never loads an earlier file.
- The S3 prefix starts with the environment, then holds the feed prefix.
- Production uses `prod`. Branch deployments use `stg`. Local runs use `dev/<user>`.
- The load uses only files that its own run, or a run that it re-executes, staged.
- The load reads and records the version inside its transaction. A concurrent load cannot commit an older version after a newer one.
- The DELETE and the COPY run in one transaction. If the COPY fails, the table keeps its old rows.
- The load commits only when the COPY loads every staged file. If the COPY loads fewer files, the load undoes the DELETE.
- An empty snapshot stops the run before any change query. The table keeps its rows and its recorded version.
- Only `upc_custom_attr` accepts an empty snapshot. SharkNinja has no custom attributes in Walmart today.
- The COPY uses `FORCE = TRUE`. Without it, Snowflake can skip a file that it loaded before, even after the DELETE removed its rows.
- The COPY uses `USE_LOGICAL_TYPE = TRUE`. Without it, Walmart's timestamps load as wrong numbers.
- An incremental table with no changed values keeps its rows. The load still records the version.
- A load with a version older than the recorded one stops before its COPY and undoes its DELETE. Run the whole job again to clear the error.
- The Snowflake asset uses the pool `scintilla_<table>_load` (CA: `scintilla_ca_<table>_load`, MX: `scintilla_mx_<table>_load`).
- The pool runs one load of each table at a time, once the deployment sets a limit for it.

---

## Snowflake Tables

US tables live in the `SCINTILLA` schema. CA tables live in the `SCINTILLA_CA` schema. MX tables live in the `SCINTILLA_MX` schema. Each table also has a stage, `<SCHEMA>.<TABLE>_STAGE`, over its S3 prefix.

`<SCHEMA>.LOADED_VERSIONS` has one row for each table of the feed. The row holds the table version of the last successful load and `_LOADED_AT`.

### US tables

| Table | Walmart table | Load Mode | Replace column |
|-------|---------------|-----------|----------------|
| `SCINTILLA.OMNI_ITEM_DIM` | `omni_item_dim` | DELETE all + COPY | - |
| `SCINTILLA.OMNI_SALES` | `omni_sales` | DELETE changed values + COPY | `bus_dt` |
| `SCINTILLA.STORE_SALES` | `store_sales` | DELETE changed values + COPY | `bus_dt` |
| `SCINTILLA.UPC_ATTR` | `upc_attr` | DELETE all + COPY | - |
| `SCINTILLA.UPC_CUSTOM_ATTR` | `upc_custom_attr` | DELETE all + COPY | - |
| `SCINTILLA.ITEM_AFFINITY` | `item_affinity` | DELETE changed values + COPY | `wm_yr_wk_nbr` |
| `SCINTILLA.CALENDAR_DIM` | `calendar_dim` | DELETE all + COPY | - |
| `SCINTILLA.UPC_SALES` | `upc_sales` | DELETE changed values + COPY, latest 8 weeks | `wm_yr_wk_nbr` |
| `SCINTILLA.STORE_DIM` | `store_dim` | DELETE all + COPY | - |
| `SCINTILLA.DC_DIM` | `dc_dim` | DELETE all + COPY | - |
| `SCINTILLA.DC_INVT` | `dc_invt` | DELETE changed values + COPY | `invt_dt` |
| `SCINTILLA.STORE_INVT` | `store_invt` | DELETE changed values + COPY | `bus_dt` |
| `SCINTILLA.ECOM_INVT` | `ecom_invt` | DELETE changed values + COPY | `rpt_dt` |
| `SCINTILLA.ECOM_INSTOCK_PCT` | `ecom_instock_pct` | DELETE changed values + COPY | `rpt_dt` |
| `SCINTILLA.FC_ECOM_INSTOCK_PCT` | `fc_ecom_instock_pct` | DELETE changed values + COPY | `rpt_dt` |
| `SCINTILLA.STORE_FULFILLMENT` | `store_fulfillment` | DELETE changed values + COPY | `bus_dt` |
| `SCINTILLA.ECOM_RETURNS` | `ecom_returns` | DELETE changed values + COPY | `bus_dt` |
| `SCINTILLA.ECOM_PRODUCT_CONTENT_SCORE` | `ecom_prod_cntnt_score` | DELETE all + COPY | - |
| `SCINTILLA.STORE_RETURNS` | `store_returns` | DELETE changed values + COPY | `rtn_dt` |
| `SCINTILLA.DIGITAL_TRANSACTABILITY` | `digital_transactability` | DELETE changed values + COPY | `rpt_dt` |
| `SCINTILLA.DC_ALIGNMENT` | `dc_alignment` | DELETE all + COPY | - |
| `SCINTILLA.BKRM_ADJ` | `bkrm_adj` | DELETE changed values + COPY | `invt_adj_dt` |
| `SCINTILLA.OOS_ROOT_CAUSE` | `oos_root_cause` | DELETE changed values + COPY | `bus_dt` |

### CA tables

The CA feed loads 17 of the US tables with the same load settings. Each has the same name in `SCINTILLA_CA`.

The 17 tables are `OMNI_ITEM_DIM`, `OMNI_SALES`, `STORE_SALES`, `UPC_ATTR`, `ITEM_AFFINITY`, `CALENDAR_DIM`, `UPC_SALES`, `STORE_DIM`, `DC_DIM`, `DC_INVT`, `STORE_INVT`, `STORE_FULFILLMENT`, `ECOM_RETURNS`, `ECOM_PRODUCT_CONTENT_SCORE`, `STORE_RETURNS`, `DC_ALIGNMENT` and `BKRM_ADJ`.

One more table exists only in CA:

| Table | Walmart table | Load Mode | Replace column |
|-------|---------------|-----------|----------------|
| `SCINTILLA_CA.IMPORT_DC_ALGN` | `import_dc_algn` | DELETE all + COPY | - |

- The code keeps `invt_adj` commented out. The CA share has it, but no report uses it yet.
- To load it, uncomment its entry in `_CA_ONLY_TABLES`.

### MX tables

The MX feed loads the 17 tables of the CA list, but not `IMPORT_DC_ALGN`. Each has the same name in `SCINTILLA_MX`.

The load settings match the US settings, with one change:

| Table | Walmart table | Load Mode | Replace column |
|-------|---------------|-----------|----------------|
| `SCINTILLA_MX.STORE_SALES` | `store_sales` | DELETE changed values + COPY | `visit_local_dt` |

- The US and CA `STORE_SALES` tables use `bus_dt`.
- The MX `STORE_SALES` table has no `bus_dt` column.
- `MX_SHARED_TABLES` takes the replace column from `_MX_REPLACE_BY`. Other tables keep their US replace column.

### Columns

Table columns:

| Column | Type | Content |
|--------|------|---------|
| One column for each Walmart column | Mapped from the Delta type | The upper-case Walmart column name, quoted |
| `RAW_DATA` | `VARIANT` | The full Walmart row. `UPC_SALES`, `STORE_INVT` and `DIGITAL_TRANSACTABILITY` do not have this column. |
| `_TABLE_VERSION` | `NUMBER` | The Delta table version of the load |
| `_SOURCE_FILE` | `STRING` | The staged file that held the row |
| `_LOADED_AT` | `TIMESTAMP_TZ NOT NULL` | The time of the COPY |

Type mapping:

| Delta type | Snowflake type |
|------------|----------------|
| `string` | `VARCHAR` |
| `integer`, `long`, `short`, `byte` | `NUMBER(38,0)`. A wider Walmart integer then needs no change. |
| `decimal(p,s)` | `NUMBER(p,s)` |
| `double`, `float` | `FLOAT` |
| `boolean`, `date`, `binary` | `BOOLEAN`, `DATE`, `BINARY` |
| `timestamp`, `timestamp_ntz` | `TIMESTAMP_NTZ`. A `timestamp` value is UTC. |
| A nested type | `VARIANT` |

Column changes:

- When Walmart adds a column, the load adds it with `ALTER TABLE`.
- When Walmart sends more digits at the same scale, the load widens the column with `ALTER COLUMN`.
- An incompatible type change stops the load before the DELETE. The error names the column and both types.
- When Walmart drops a column, the load keeps its Snowflake column. Replacement rows hold NULL in that column. Untouched rows keep their old values.
- The asset check `columns_match_walmart` warns and names the added and dropped columns.

---

## Jobs and Schedules

| Job | Schedule (Pacific) | Cron | Notes |
|-----|---------------|------|-------|
| `scintilla_ingest` | 06:30 Pacific daily | `30 6 * * *` in `America/Los_Angeles` | All 46 US assets (`feed=us`). Schedule `scintilla_ingest_schedule`. |
| `scintilla_upc_sales_full_reload` | 09:30 Pacific on the 1st of each month | `30 9 1 * *` in `America/Los_Angeles` | The 2 US `upc_sales` assets, with `full_reload` set. Schedule `scintilla_upc_sales_full_reload_schedule`. |
| `scintilla_ca_ingest` | 06:30 Pacific daily | `30 6 * * *` in `America/Los_Angeles` | All 36 CA assets (`feed=ca`). Schedule `scintilla_ca_ingest_schedule`. |
| `scintilla_ca_upc_sales_full_reload` | 09:30 Pacific on the 1st of each month | `30 9 1 * *` in `America/Los_Angeles` | The 2 CA `upc_sales` assets, with `full_reload` set. Schedule `scintilla_ca_upc_sales_full_reload_schedule`. |
| `scintilla_mx_ingest` | 06:30 Pacific daily | `30 6 * * *` in `America/Los_Angeles` | All 34 MX assets (`feed=mx`). Schedule `scintilla_mx_ingest_schedule`. |
| `scintilla_mx_upc_sales_full_reload` | 09:30 Pacific on the 1st of each month | `30 9 1 * *` in `America/Los_Angeles` | The 2 MX `upc_sales` assets, with `full_reload` set. Schedule `scintilla_mx_upc_sales_full_reload_schedule`. |

- Each feed has its own job. A failure in one country does not stop the other countries.
- The US, CA and MX schedules start at the same time.
- DEV stops all six schedules. STG and PROD run them.
- Branch deployments run as STG, so their schedules run too.
- The daily job starts after Walmart writes the previous day's files, at approximately 04:30-06:00 Pacific.
- The monthly reload starts three hours after the daily job. It loads the `upc_sales` weeks that the daily job skips.

---

## Module Structure

```
sharkninja/scintilla/
|-- __init__.py
|-- _api.py              # Delta Sharing client: token, locate, query, changes, download
|-- _constants.py        # Feed and SharedTable config, US, CA and MX table lists, retry and schedule constants
|-- _parquet.py          # Adds missing partition columns, removes change rows
|-- _schema.py           # Delta to Snowflake column types
|-- _snowflake.py        # BaseClient subclass that runs the domain SQL
|-- definitions.py       # Daily job and monthly reload job for each feed, and their schedules
|-- scintilla.md
|-- assets/
|   |-- __init__.py
|   |-- tables.py        # Two-asset chain for each SharedTable of each feed
|-- sql/
|   |-- .sqlfluff
|   |-- add_column.sql
|   |-- alter_column_type.sql
|   |-- create_loaded_versions.sql
|   |-- copy_staged.sql
|   |-- create_table.sql
|   |-- delete_rows.sql
|   |-- record_loaded_version.sql
|   |-- select_last_loaded_version.sql
|   |-- select_recorded_version.sql
|   |-- select_table_columns.sql
```

---

## API Details

### Walmart Profile

Each feed reads its own Walmart Delta Sharing profile from its own variable.

| Feed | Variable | Share name starts with |
|------|----------|------------------------|
| US | `WALMART_CLOUD_FEEDS_PROFILE` | `us_` |
| CA | `WALMART_CLOUD_FEEDS_PROFILE_CA` | `ca_` |
| MX | `WALMART_CLOUD_FEEDS_PROFILE_MX` | `mx_` |

- Walmart issues a separate profile for each country. The US profile cannot open the CA or MX share.
- If a profile opens a share for the wrong country, the `files_s3` asset stops before it stages any file.
- Locally, put each profile JSON on one line in `.env`. Git does not track `.env`.
- In Dagster Cloud, set all three variables as secrets in each deployment that runs the jobs.
- Without the CA variable, the `scintilla_ca_ingest` job fails. The US job still runs.
- Without the MX variable, both MX jobs fail. The US and CA jobs still run.
- Format: [Delta Sharing profile](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md#profile-file-format), OAuth version.

```json
{
  "shareCredentialsVersion": 2,
  "type": "oauth_client_credentials",
  "endpoint": "https://<walmart sharing host>/<path>",
  "tokenEndpoint": "https://<walmart identity host>/<token path>",
  "clientId": "<client id from Walmart>",
  "clientSecret": "<client secret from Walmart>"
}
```

- A staging client id works only on the staging endpoints.
- The values come from Walmart. Never put real values in the repository, a ticket or a chat.

### Authentication

- The token request is a `POST` to the token endpoint in the profile. It uses the OAuth client credentials grant.
- The request sends the client id and secret in an `Authorization: Basic` header. The form body is `grant_type=client_credentials`.
- A token lasts 30 minutes (`expires_in` in the response). The client requests a new token 5 minutes before the old one expires.
- If the response has no `expires_in`, the client assumes 30 minutes.
- The client sends `Authorization: Bearer <token>` to the sharing server. File downloads do not send a token.
- Each attempt, retries included, gets a current token. Retry waits can outlast a token.

### Pagination

- The list endpoints send `maxResults=500`.
- The client sends `pageToken` with the `nextPageToken` value from the previous page.
- The client stops when a response has no `nextPageToken`.

### Rate Limiting

- The client retries HTTP 429, every 5xx code, and connection errors. It makes up to 5 retries for each request.
- A connection error message keeps only the error type. The error text can hold the pre-signed URL.
- An HTTP error message holds the label and the status only. A response body can echo a credential or a URL.
- The wait is the `Retry-After` value, in seconds or as an HTTP date. Without that header, the waits are 1, 2, 4, 8, and 16 seconds.
- The maximum wait is 300 seconds. Each request has a 60-second timeout.

### Table Query

- Each query sends `delta-sharing-capabilities: responseformat=delta;readerfeatures=deletionvectors,columnmapping`.
- Walmart rejects other capability values with HTTP 400 `AUTHORIZATION_FAILURE`. That error does not show the real cause.
- The response must include the `Delta-Table-Version` header. Without it, the run fails.
- The response holds one JSON action on each line: `protocol`, `metaData`, then one `file` for each data file.
- The client stops on any other action. It does not skip data that it cannot read.
- A file with a deletion vector stops the load. The raw file still holds the deleted rows.
- With column mapping, a file column can have another name. Only `store_invt` uses it today, and its file names match.
- The load reads file columns by table column name. A column with another file name stops the load.

### Change Query

- The change query sends `startingVersion` (the last loaded version plus 1) and `endingVersion` (the snapshot version).
- Each change line holds exactly one `add` or `remove` action. The client reads its partition value. Those values are the changed values.

### File Downloads

- Each `file` action has a pre-signed URL, an `id`, a `size`, and its partition values.
- The download request has no bearer token. The pre-signed URL is the only credential.
- The client writes each file in chunks of 1 MiB (1,048,576 bytes). If the byte count differs from `size`, the run fails.
- If the connection drops during a transfer, the client restarts that file from the beginning, up to 5 times.
- Logs and errors name the file `id`, never the URL. A pre-signed URL works as a credential until it expires.
- The run stages 8 files at a time. Each thread uses its own HTTP session.
- A pre-signed URL expires at its `expirationTimestamp`, about 60 minutes after Walmart issues it. A large table takes longer than that to stage.
- Before a download, if the URL expires within 5 minutes, the client queries the same table version again for new URLs.
- Retry waits can outlast a URL. If a download fails after its URL expires, the client gets new URLs and downloads the file once more.
- If that query lists other files, the run stops. The load must not mix table versions.
