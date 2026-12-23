# Carat Spend

Dagster pipeline for ingesting the Carat Spend daily CSV snapshot from the SFTP US East S3 bucket into Snowflake.

---

## Overview

This module loads a daily export delivered by Carat Spend as a CSV file to the shared `sftp-us-east-1` S3 bucket. The upstream files appear under the `carat/To_SharkNinja` prefix and match the pattern `SharkNinja_DataTransfer_*.csv`.

The pipeline is implemented with DLT assets and runs under the `Carat_spend` asset group. It loads the CSV into a Snowflake table named `carat_spend_export`.

---

## Data Source

| Source | Location | Delivery pattern | File pattern |
|--------|----------|------------------|--------------|
| Carat Spend | S3 bucket `sftp-us-east-1` | Full snapshot, daily | `carat/To_SharkNinja/SharkNinja_DataTransfer_*.csv` |

### S3 bucket details

- Bucket URL: `s3://{SFTP_S3_BUCKET}` where `SFTP_S3_BUCKET` comes from `sharkninja.common.constants`.
- Source prefix: `carat/To_SharkNinja`.
- The implementation only considers vendors with `vendor = "carat_spend"` from `VENDOR_CONFIGS`.
- `VENDOR_CONFIGS` defines `header=0`, `file_glob="SharkNinja_DataTransfer_*.csv"`, and `prefix="carat/To_SharkNinja"`.

---

## Module constants

- `GROUP_NAME` = `Carat_spend` is used for the DLT asset group and schema naming.
- `TABLE_NAME` = `carat_spend_export` is the DLT target table name.
- `BUCKET_URL` is derived from `SFTP_S3_BUCKET` and used for filesystem source construction.

---

## Architecture

The module consists of a DLT source, a DLT pipeline, and a Dagster asset wrapper.

### DLT source

The `carat_spend_source` dlt source:

- reads AWS credentials from `DAGSTER_AWS_ACCESS_KEY_ID` and `DAGSTER_AWS_SECRET_ACCESS_KEY` via `dagster.EnvVar()`.
- selects the latest matching file under the configured prefix using `_get_latest_s3_file_glob()`.
- falls back to the static `file_glob` pattern during Dagster UI initialization if credentials are placeholder values.
- creates a `filesystem` source using `dlt.sources.filesystem.filesystem()` with `AwsCredentials`.
- supports an optional `target_file_key` override to process an explicit S3 key.

### File discovery and selection

- `_get_latest_s3_file_glob()` lists objects under `carat/To_SharkNinja` using `boto3.client("s3")`.
- It matches object keys against `SharkNinja_DataTransfer_*.csv` using `fnmatch`.
- If multiple matching objects exist, it picks the latest object by lexicographic key ordering.
- If no matching object exists, it returns a safe fallback glob string: `NON_EXISTENT_FALLBACK_PATTERN_SAFE_STOP`.

### Data extraction

`create_load_data_resource()` defines a DLT resource that:

- reads the CSV into a Pandas DataFrame with `pd.read_csv(..., engine="c", low_memory=True)`.
- strips empty columns and any `Unnamed:` columns.
- trims whitespace from header names.
- yields rows as dictionaries and adds `_raw_filename` from `file_url`.
- raises a `RuntimeError` (which bubbles out as a `ResourceExtractionError` in tests) if the file opened successfully but contained no valid rows.
- applies a table hint to name the target Snowflake table `carat_spend_export`.

### DLT pipeline and asset

- `carat_spend_pipeline` is defined with `pipeline_name="carat_spend_pipeline"`, `destination="snowflake"`, and `dataset_name="SFTP_US_EAST_1"`.
- `carat_spend_assets` is decorated with `@dlt_assets(...)` and uses the `Carat_spend` asset group.
- The asset sets DLT environment variables before execution to enforce single-threaded extraction, optimized parallel normalization parameters, and longer Snowflake timeouts.
- It renames environment variables using `constants.DLT_ENV_VAR_MAPPING` via `rename_env_vars()`.
- It reads an optional `s3_key` from Dagster run tags to force a specific target file.
- It performs a pre-flight validation step before execution:
  - resolves the latest matching file key when no explicit S3 target is provided
  - exits safely if no file is found in S3, avoiding table truncation
  - checks the most recent successful materialization for `processed_file_name`
  - skips execution when the current file matches the last-loaded file
- It re-instantiates the DLT source dynamically at runtime with `target_file_key` set to the explicit or resolved file path.
- After successful execution, it attaches `processed_file_name` metadata to yielded outputs for historical tracking.
- It catches `PipelineStepFailed` and `RuntimeError` to log the failure before re-raising.

---

## Snowflake target

| Target | Table name | Group/schema | Load method |
|--------|------------|--------------|-------------|
| Carat Spend export | `carat_spend_export` | `Carat_spend` | DLT → Snowflake via DLT destination |

- The destination Snowflake database is resolved at runtime from the `SNOWFLAKE_DATABASE` environment variable.
- The schema and asset group are both `Carat_spend`.
- The table name is fixed by the DLT resource hint and the `TABLE_NAME` constant.

---

## Jobs and schedule

| Dagster object | Name | Description |
|----------------|------|-------------|
| Asset job | `carat_spend_job` | Runs the `Carat_spend` asset group |
| Schedule | `carat_spend_schedule` | Daily schedule at **03:30 AM US Eastern** time |

### Schedule behavior

- The schedule is defined in `definitions.py` with `execution_timezone="America/New_York"`.
- It is intended to run daily after the upstream Carat Spend snapshot has been delivered.
- The schedule is marked as active by default using `env_id.default_schedule_status`.

---

## Module structure

sharkninja/carat_spend/
|-- init.py
|-- _constants.py         # Vendor configs, bucket URL, table and group constants
|-- definitions.py        # Dagster Definitions, job, and schedule wiring
|-- carat_spend.md        # This document
|-- assets/
|-- main.py               # DLT source, pipeline, and asset implementation