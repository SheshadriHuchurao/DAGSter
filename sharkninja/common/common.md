# Common

Shared foundation for every Dagster data domain: resources, the domain/data-set/partition abstractions, the Snowflake loader, and cross-cutting utilities.

---

## Overview

`sharkninja.common` is a library module, not a pipeline. It defines no assets, jobs, or schedules of its own. Instead it provides the building blocks that the other domain modules import: the shared resource `Definitions`, the `division` type hierarchy that names domains and data sets, a Snowflake client that creates schemas/stages/tables and loads staged files, connection resources for SFTP, SharePoint, Oracle ATP, and headless Chrome, and a grab-bag of utility functions for S3 uploads, CSV conversion, timestamps, and SQL escaping.

Roughly 200 modules across `sharkninja/` import from `common`. The resource `Definitions` in `common/definitions.py` is merged first in the top-level `sharkninja/definitions.py`, so its resources (`snowflake`, `s3_resource`, `sling`, etc.) are available to every domain's assets by name.

### Consumers

`common` sits below every other domain. Its `defs` are combined with each domain's `defs` via `dagster.Definitions.merge(...)`:

```python
# sharkninja/definitions.py
defs = dagster.Definitions.merge(
    common_definitions.defs,   # shared resources, merged first
    dtc_shipment_definitions.defs,
    amzn_sp_definitions.defs,
    ...
)
```

---

## Shared Resources

Defined in `common/definitions.py` and exposed by resource key. Domain assets reference these keys in their `required_resource_keys` or resource-typed parameters.

| Resource Key | Type | Purpose |
|--------------|------|---------|
| `snowflake` | `SnowflakeResource` | EU Snowflake account (`sharkninja_eu.eu-west-1`); primary warehouse for most domains |
| `snowflake_us` | `SnowflakeResource` | North America Snowflake account (`sharkninja.us-east-1`) |
| `s3_resource` | `S3Resource` | Legacy shared-company S3 (`eu-west-2`); deprecated |
| `new_s3_resource` | `S3Resource` | Data-team-owned S3 account `007705616933` (`us-east-1`); preferred |
| `io_manager` | `S3PickleIOManager` | Default pickle IO manager on the data-team bucket |
| `sling` | `SlingResource` | Sling connections for SFTP, Snowflake, and S3 (incl. an AWS COPY variant) |
| `dlt_resource` | `DagsterDltResource` | dlt embedded-ELT resource |

The EU Snowflake resource authenticates via key-pair in every environment: `DEV` loads the private key from a local file path, while `STG`/`PROD` load the private key value directly; both supply a private key passphrase. Only `PROD` additionally sets the `DAGSTER_ADMIN` role. The US Snowflake resource inherits its `database`, `user`, and `role` from the EU resource's arguments (when those keys are present) and uses its own warehouse. It authenticates via `externalbrowser` in `DEV`, and via key-pair (its own private key and passphrase) in `STG`/`PROD`. Sling's Snowflake connections (`sling_snowflake_additional_arguments`) also use key-pair auth in every environment: `DEV` loads the private key from a local file path, while `STG`/`PROD` decode a base64-encoded private key value (falling back to no extra args if it isn't set); both non-empty cases supply a private key passphrase. This replaces the prior password-based auth for `STG`/`PROD`.

---

## Core Abstractions

`common/division.py` defines the hierarchy that names and locates data. Every partitioned load in the project resolves an S3 key through these types.

```
DomainName                 (e.g. "amzn_sp")  -> Snowflake schema
  |
  +-- DataSetDef                              -> one data set within a domain
        |                                        path = <env>/<domain>/<data-set>
        |
        +-- UnpartitionedDataSetDef            -> single file (path + extension)
        |
        +-- PartitionedDataSetDef              -> many files, one per partition
              |
              +-- DailyPartitionDef            -> .../YYYY/MM/DD.csv.gz
              +-- HourlyPartitionDef           -> .../YYYY/MM/DD/HH.csv.gz
```

- `DomainName` / `DataSetName` validate their input and expose a `.hyphenated` form used to build S3 paths.
- A `DataSetDef`'s `path` is rooted at `env_id.path`, so the same code writes to environment- and (in DEV) user-scoped prefixes without changing call sites.
- `partition_utils.build_partition_def` maps a Dagster partition key (`"2024-10-05"` or `"2024-10-05-15:00"`) to the matching `DailyPartitionDef` / `HourlyPartitionDef`.

### Environment detection

`common/env_id.py` detects the deployment environment (`DEV`, `STG`, `PROD`) from Dagster Cloud signals and derives:

- `path` - the relative storage prefix (DEV additionally nests under the OS user).
- `default_sensor_status` / `default_schedule_status` - `RUNNING` outside DEV, `STOPPED` in DEV, so local runs don't fire schedules.

---

## Snowflake Loader

`common/snowflake.py` provides `Client` (and its `BaseClient`) - the shared path from an S3 stage into a Snowflake table. It reads the SQL templates in `common/sql/` and the domain's own `sql/` directory.

Typical partitioned load (driven by `partition_utils`):

```
create_and_set_schema  -->  create_stage  -->  create_tags
        -->  create_table_<data_set> (domain SQL)  -->  tag_table
        -->  COPY INTO / MERGE staged partition files into the table
```

Key `Client` methods:

| Method | Purpose |
|--------|---------|
| `set_up` | Create schema, stage, and tags |
| `create_table_declare_schema` | Create a table from the domain's explicit `create_table_<name>.sql` |
| `create_table_infer_schema` | Create a table by inferring columns, then widen numeric precision to `NUMBER(38, scale)` |
| `copy_partitions_into_table` | `COPY INTO` the listed partition files (append) |
| `merge_partitions_into_table` | `COPY` into a batch table, then `MERGE` on the table's primary key (upsert) |
| `copy_into_table_loaded_time` | `COPY` a single file and stamp `_loaded_at` |
| `copy_file_into_table` | Create the table and load one file, with optional header-based column mapping |
| `truncate_table` | `TRUNCATE` the table |
| `copy_into_table` | Deprecated; use `copy_partitions_into_table` |

Header-based loads (`_build_column_mapper`) align source-file columns to table columns by normalized name, load missing table columns as `NULL`, ignore extra source columns, and warn on both. The system columns `_loaded_at` / `loaded_at` and `_file_name` / `file_name` are populated by the loader rather than the source file.

### Shared SQL Templates

`common/sql/` holds the domain-agnostic templates that `Client` formats with a field mapping. Domain-specific `create_table_<name>.sql` files live in each domain's own `sql/` directory, not here.

| Template | Role |
|----------|------|
| `create_and_set_schema.sql` | `CREATE SCHEMA IF NOT EXISTS` + `USE SCHEMA` |
| `create_stage.sql` / `create_or_replace_stage.sql` | Create an S3-backed external stage |
| `create_tags.sql` / `tag_table.sql` | Define and set the `git_hub_repo` / `dagster_job` / `dagster_op` tags |
| `create_table.sql` | File-format + inferred-schema table creation |
| `show_columns.sql` / `get_column_names.sql` / `get_primary_key.sql` | Introspect table columns and primary key |
| `increase_precision.sql` | Widen a numeric column to `NUMBER(38, scale)` |
| `copy_into_table.sql` / `copy_into_table_loaded_time.sql` / `copy_partitions_into_table.sql` | `COPY INTO` variants |
| `create_batch_table.sql` / `copy_into_batch_table.sql` / `merge.sql` | Staging-table + `MERGE` upsert path |
| `truncate_table.sql` | `TRUNCATE TABLE` |

---

## Connection Resources and Clients

Beyond the Snowflake loader, `common` bundles reusable clients for the external systems that domains pull from. AWS credentials embedded in generated SQL are masked by `utils.redact_aws_credentials` before any logging.

| Module | Provides | External System |
|--------|----------|-----------------|
| `sftp.py` | `Resource` (paramiko SFTP client), `get_sftp_files_with_dlt`, `archive`, `list_attr` / `list_attr_tolerating_missing_directory` (directory listings filtered of subdirectories and Excel `~$` lock files), `close_client` | SFTP (port 22), dlt filesystem source |
| `share_point.py` | `Resource` for the Documents library, folder helpers | SharePoint / Microsoft Graph |
| `oracle_atp.py` | `OracleATPResource` (wallet fetched from S3) | Oracle ATP |
| `chrome_browser.py` | `ChromeBrowserResource` (headless Chrome; includes helper to download chromedriver from S3, but defaults to image-installed binaries) | Selenium / Chrome |
| `dbt.py` | `trigger_dbt_job_run(context, job_id)` | dbt Cloud API |
| `new_horizon_utils.py` | S3 / SFTP / Snowflake helpers and YAML config loading for the New Horizon domains | S3, SFTP, Snowflake |
| `alternative_snowflake.py` | `get_authentication_arguments()` - deprecated, temporary key-pair auth helper for `snowflake.connector.connect` call sites that don't yet use `sharkninja.common.snowflake` | Snowflake |

---

## Utilities

Cross-cutting helpers imported throughout the project:

- `utils.py` - `AssetLoader` (load assets under a group name), `define_asset_job` (asset job with a `domain` tag), `skip_reason_if_job_running` (serialize a schedule's runs), SFTP download helpers (`download_file_from_sftp`; `download_files_from_sftp` for a batch over one connection) and S3 upload helpers, `read_excel_sheets` (one named sheet from each of many workbooks, read as text and concatenated with `_raw_filename`/`_row_number` provenance) and `write_data_frame_to_csv` (the dialect `Client.copy_file_into_table` loads), `to_snake_case`, `convert_to_csv` (JSON to gzip CSV, PII omitted), `redact_aws_credentials`, and Snowflake identifier/literal escaping.
- `partition_utils.py` - build `PartitionDef`s from context keys and load partitions into Snowflake via `Client`.
- `timestamp_utils.py` - `DateRange` plus conversions between Dagster hourly partition keys and Zulu timestamps.
- `asset_config.py` - `dagster.Config` shapes (`FileFeedConfig`, `SFTPConfig`) for run-time asset configuration.
- `enum.py` - `NameEnum`, a `StrEnum` whose `auto()` value is the uppercased member name.
- `secret_logging_guard.py` - a static AST checker that blocks logging raw secret values; run as a CLI over `--paths`.

---

## Module Structure

```
sharkninja/common/
|-- __init__.py
|-- alternative_snowflake.py # Deprecated key-pair auth helper for direct snowflake.connector.connect call sites
|-- asset_config.py          # dagster.Config shapes for asset run config
|-- chrome_browser.py        # Headless Chrome resource (defaults to image-installed binaries; includes helper to download chromedriver from S3)
|-- common.md
|-- constants.py             # Shared buckets, compute-kind labels, time constants
|-- dbt.py                   # Trigger dbt Cloud job runs
|-- definitions.py           # Shared resource Definitions (merged into top-level)
|-- division.py              # Domain / data-set / partition type hierarchy
|-- enum.py                  # NameEnum StrEnum helper
|-- env_id.py                # Deployment environment + path/status detection
|-- new_horizon_utils.py     # S3/SFTP/Snowflake helpers for New Horizon domains
|-- oracle_atp.py            # Oracle ATP resource (wallet from S3)
|-- partition_utils.py       # Build PartitionDefs; load partitions into Snowflake
|-- secret_logging_guard.py  # Static guard against logging raw secrets
|-- sftp.py                  # SFTP resource, dlt filesystem source, archive helper
|-- share_point.py           # SharePoint / Microsoft Graph resource
|-- snowflake.py             # Snowflake Client: schema/stage/table + load methods
|-- timestamp_utils.py       # DateRange and partition-key/Zulu conversions
|-- utils.py                 # Asset loading, SFTP/S3, Excel-to-CSV, SQL escaping, redaction
|-- sql/                     # Domain-agnostic SQL templates used by the Client
|   |-- copy_into_batch_table.sql
|   |-- copy_into_table.sql
|   |-- copy_into_table_loaded_time.sql
|   |-- copy_partitions_into_table.sql
|   |-- create_and_set_schema.sql
|   |-- create_batch_table.sql
|   |-- create_or_replace_stage.sql
|   |-- create_stage.sql
|   |-- create_table.sql
|   |-- create_tags.sql
|   |-- get_column_names.sql
|   |-- get_primary_key.sql
|   |-- increase_precision.sql
|   |-- merge.sql
|   |-- show_columns.sql
|   |-- tag_table.sql
|   |-- truncate_table.sql
```
