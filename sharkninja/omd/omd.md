# OMD

Dagster pipeline for ingesting OMD vendor export files from S3 into Snowflake through a DLT-based asset pipeline.

---

## Overview
 
This module watches for OMD-delivered CSV files in the shared SFTP/S3 landing area, reads the latest matching file from the OMD vendor folder, and loads the contents into the Snowflake table `omd_export` in the `omd` schema. The implementation is intentionally lightweight: it relies on Dagster + DLT for extraction and load, while using a small amount of Python logic to locate the correct file, normalize the CSV, and surface the data as a Dagster asset.

### Data source

The module is configured to scan the vendor drop folder:

- Prefix: `omd/To_SharkNinja`
- Expected filename pattern: `mrt_export__sharkninja_digital_full_*_1.csv`

The file is discovered from the S3 bucket configured by the shared common constants and then processed as a CSV payload.

---

## Architecture

```text
OMD file drop in S3
        |
        v
S3 object discovery (latest matching file)
        |
        v
DLT filesystem source
        |
        v
CSV parsing and normalization
        |
        v
Dagster asset / DLT pipeline
        |
        v
Snowflake table: omd_export
```

### Processing flow

1. The module resolves the S3 prefix and filename pattern from the OMD constants.
2. It finds the most recent matching object in the configured S3 bucket.
3. The CSV is read with pandas and normalized by:
   - trimming column names,
   - removing unnamed (blank-header) columns,
   - skipping files that contain no usable rows.
4. Each row is emitted as a record and handed to the DLT pipeline. Columns that are entirely empty for the whole file are hinted as text so DLT still adds them (it can't infer a type from an all-null column).
5. The DLT pipeline writes the data into Snowflake with the table name `omd_export`, adding new columns automatically as they appear in the CSV.

The code path is implemented in [sharkninja/omd/assets/main.py](assets/main.py), while the module wiring lives in [sharkninja/omd/definitions.py](definitions.py).

---

## Assets and pipeline

### Asset

| Asset | Type | Destination | Notes |
|------|------|-------------|-------|
| `omd_assets` | Dagster asset backed by DLT | Snowflake table `omd_export` | Produced from the OMD S3 source and grouped under the `omd` domain |

The asset is declared with the DLT source `omd_source()` and the pipeline `omd_pipeline`, both configured in the asset module.

### DLT source behavior

The DLT source is designed to be resilient during definition-time loading in the Dagster UI:

- If AWS credentials are unavailable during startup, the source uses safe mock values so the environment can initialize without failing.
- At runtime, the source re-evaluates the S3 location and fetches the latest matching file from the bucket.
- If a discovered file exists but contains no usable rows, the pipeline aborts with a runtime error.

---

## Jobs and schedules

| Component | Definition | Notes |
|-----------|------------|-------|
| Job | `omd_job` | A Dagster asset job selecting the `omd` asset group |
| Schedule | `omd_schedule` | Runs daily at `02:20` with `America/New_York` timezone |

 The schedule's default status follows `env_id.default_schedule_status` (RUNNING in STG/PROD, STOPPED in DEV)

---

## Configuration and environment

### Constants

The module-specific constants are declared in [sharkninja/omd/_constants.py](_constants.py):

- `BUCKET_URL`: derived from the shared SFTP/S3 bucket constant
- `GROUP_NAME`: `omd`
- `TABLE_NAME`: `omd_export`
- `VENDOR_CONFIGS`: describes the S3 prefix and the expected filename glob

### Environment variables

The asset uses the following environment variables for S3 access:

- `DAGSTER_AWS_ACCESS_KEY_ID`
- `DAGSTER_AWS_SECRET_ACCESS_KEY`

These are consumed through Dagster `EnvVar()` accessors during source initialization.

---

## Snowflake behavior

The data lands in Snowflake through DLT's Snowflake destination, not through a hand-written SQL copy step. The table target is the `omd_export` table, and the pipeline uses the `SFTP_US_EAST_1` dataset name in the DLT pipeline definition.

This means the module is primarily a file-to-Snowflake ingestion pattern rather than a custom SQL-based transformation pipeline.

---

## Module structure

```text
sharkninja/omd/
|-- __init__.py
|-- _constants.py
|-- definitions.py
|-- omd.md
|-- assets/
|   |-- __init__.py
|   |-- main.py
```
