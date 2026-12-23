# Dagster Components

Reusable Dagster components for common data pipeline patterns.

---

## SFTP Export Component

The `SftpExportComponent` exports Snowflake query results to SFTP destinations. It supports:

- **Multiple reports per job** - Define multiple SQL queries, each exported to its own SFTP directory
- **Parallel execution** - All reports run in parallel using Dagster's multiprocess executor
- **Consistent timestamps** - All reports in a job run share the same timestamp for filename consistency
- **Flexible output formats** - Supports both Excel (`.xlsx`) and CSV (`.csv`) formats
- **Automatic directory creation** - Creates remote SFTP directories if they don't exist
- **Directory cleanup** - Removes existing files in the target directory before uploading

### Quick Start

#### 1. Create Your Project Structure

Follow the standard project structure under `sharkninja/`:

```
sharkninja/your_project/
├── __init__.py
├── _constants.py
├── definitions.py
├── assets/
│   └── __init__.py
└── sql/
    ├── report_one.sql
    └── report_two.sql
```

#### 2. Define Constants

**`_constants.py`**
```python
"""Constants for your export module."""

from typing import Final

DOMAIN: Final = "your_project"
SCHEDULE_CRON: Final = "0 7 * * *"  # Daily at 7am
TIMEZONE: Final = "America/New_York"
DEFAULT_FILE_FORMAT: Final = "xlsx"  # or "csv"
```

#### 3. Add SQL Queries

Create `.sql` files in the `sql/` directory with your Snowflake queries:

**`sql/report_one.sql`**
```sql
SELECT
    column1,
    column2,
    SUM(amount) AS total_amount
FROM your_schema.your_table
WHERE date_column >= '2025-01-01'
GROUP BY
    ALL;
```

#### 4. Create Definitions

**`definitions.py`**
```python
"""Dagster definitions for your SFTP export."""

from pathlib import Path

import dagster
from sharkninja.common import env_id, sftp
from sharkninja.components import sftp_export_component
from sharkninja.your_project import _constants


def _load_sql(file_name: str) -> str:
    """Loads a SQL query from the sql directory."""
    sql_path = Path(__file__).parent / "sql" / file_name
    return sql_path.read_text(encoding="utf-8")


_reports = [
    sftp_export_component.SftpReportSpec(
        name="Report One",
        query=_load_sql("report_one.sql"),
        remote_dir="report_one",
    ),
    sftp_export_component.SftpReportSpec(
        name="Report Two",
        query=_load_sql("report_two.sql"),
        remote_dir="report_two",
        file_format="csv",  # Override default format for this report
    ),
]

_job = sftp_export_component.build_sftp_export_job(
    name=_constants.DOMAIN,
    reports=_reports,
    timezone=_constants.TIMEZONE,
    file_format=_constants.DEFAULT_FILE_FORMAT,
)

_schedule = dagster.ScheduleDefinition(
    job=_job,
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    jobs=[_job],
    schedules=[_schedule],
    resources={
        f"{_constants.DOMAIN}_sftp": sftp.Resource(
            host=dagster.EnvVar("YOUR_SFTP_HOST"),
            username=dagster.EnvVar("YOUR_SFTP_USER"),
            password=dagster.EnvVar("YOUR_SFTP_PASSWORD"),
        ),
    },
)
```

#### 5. Register in Main Definitions

Add your module to `sharkninja/definitions.py`:

```python
from sharkninja.your_project import definitions as your_project_definitions

defs = dagster.Definitions.merge(
    # ... existing definitions ...
    your_project_definitions.defs,
    # ... rest of definitions ...
)
```

#### 6. Configure Environment Variables

Add these to your `.env` file (local) or deployment secrets:

```
YOUR_SFTP_HOST=sftp.example.com
YOUR_SFTP_USER=username
YOUR_SFTP_PASSWORD=password
```

---

### Configuration Reference

#### SftpReportSpec

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | `str` | Yes | Human-readable report name. Used in logs and to generate filenames. |
| `query` | `str` | Yes | SQL query to execute against Snowflake. |
| `remote_dir` | `str` | Yes | SFTP directory path for this report's output. |
| `file_format` | `str` | No | Output format: `"xlsx"` or `"csv"`. Overrides job default. |

#### build_sftp_export_job()

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `name` | `str` | Yes | - | Base name for the job. Creates `{name}_job`. |
| `reports` | `list[SftpReportSpec]` | Yes | - | List of reports to export. |
| `timezone` | `str` | Yes | - | Timezone for timestamps (e.g., `"America/New_York"`). |
| `file_format` | `str` | No | `"xlsx"` | Default output format for all reports. |

---

### Output Files

Files are named using this pattern:
```
{slugified_report_name}_{YYYYMMDD_HHMMSS}.{extension}
```

**Example:** A report named "OMD Benelux" running at 2026-02-03 07:00:00 produces:
```
omd_benelux_20260203_070000.xlsx
```

---

### Job Execution Flow

```
┌─────────────────────────┐
│   generate_timestamp    │  ← Runs first, creates consistent timestamp
└───────────┬─────────────┘
            │
   ┌────────┴────────┬────────────────┬────────────────┐
   ▼                 ▼                ▼                ▼
┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐
│ Report 1 │   │ Report 2 │   │ Report 3 │   │ Report 4 │  ← Run in parallel
└──────────┘   └──────────┘   └──────────┘   └──────────┘
```

Each report op:
1. Connects to Snowflake and executes its SQL query
2. Converts results to Excel or CSV format
3. Connects to SFTP
4. Creates remote directory if needed
5. Cleans existing files in the directory
6. Uploads the new file

---

### Best Practices

1. **SQL files in `sql/` directory** - Keep queries separate from Python code for easier maintenance
2. **Use column aliases** - Always alias aggregate expressions (e.g., `SUM(x) AS total_x`)
3. **Unique remote directories** - Each report should have its own `remote_dir` to avoid file conflicts
4. **Environment variables for credentials** - Never hardcode SFTP credentials
5. **Meaningful report names** - Names appear in logs and filenames

---

### Troubleshooting

| Issue | Cause | Solution |
|-------|-------|----------|
| `ModuleNotFoundError: sftp` | Missing dependency | Ensure `dlt` package is installed |
| SFTP connection fails | Wrong credentials | Verify environment variables are set correctly |
| SQL syntax errors | Invalid query | Test query in Snowflake UI first |
| File not appearing | Wrong remote_dir | Check SFTP path and permissions |

---

### Example

See `sharkninja/omd_export/` for a complete working example that exports 4 regional reports to a shared SFTP server.

---

## Snowflake → S3 Export Component

The `SnowflakeToS3ExportComponent` exports Snowflake query results to Amazon S3. It mirrors the SFTP component's structure and is suitable for sharing data sets with downstream consumers (e.g., partners, BI tools, or other AWS services).

Key features:

- **Two execution modes** — `stream` (default; pandas chunks → temp file → multipart upload) and `copy_into` (server-side Snowflake `COPY INTO @stage`; recommended for very large exports)
- **Multiple reports per job** — each report runs in its own op
- **Parallel execution** — uses Dagster's multiprocess executor
- **Consistent timestamps** — all reports in a run share one timestamp
- **Output formats** — `csv`, `csv.gz` (recommended for large data), `xlsx`, `txt` (stream); `csv` / `csv.gz` only for `copy_into`
- **Environment-scoped S3 keys** — `env_id.path` is automatically prepended so DEV / STG / PROD writes never collide
- **Reuses shared resources** — the `snowflake` and `new_s3_resource` resources from `sharkninja.common.definitions` (no per-domain re-definition)
- **Default bucket** — `constants.NEW_AWS_BUCKET` (the data-team-controlled account)
- **Optional folder purge** — set `purge_before_upload: true` on a report to clear the destination prefix before each upload (stream mode only)
- **Per-run materialization metadata** — row count, byte size, duration, S3 URI, and purge count are emitted as op output metadata

### When to use which mode

| Mode | Use when | Notes |
|------|----------|-------|
| `stream` (default) | Result set fits comfortably in pandas chunks, or you need `xlsx` / `txt` output | Streams via the Dagster worker. Bounded memory via `chunk_size`. Supports `purge_before_upload`. |
| `copy_into` | Multi-GB exports where you want Snowflake's warehouse to write directly to S3 | Requires a pre-provisioned Snowflake external stage. CSV / CSV.gz only. `purge_before_upload` is not supported. |

### Quick Start — YAML (preferred)

Most exports can be declared as a single `defs.yaml` under `sharkninja/defs/<module>/`. The YAML loader is wired into `sharkninja/definitions.py` via `dagster.load_from_defs_folder`, so no Python registration is needed.

**`sharkninja/defs/my_export/defs.yaml`**

```yaml
type: sharkninja.components.snowflake_to_s3_export_component.SnowflakeToS3ExportComponent

attributes:
  name: my_export
  schedule: "0 6 * * *"
  timezone: America/New_York
  file_format: csv.gz
  bucket: my-destination-bucket          # optional; defaults to NEW_AWS_BUCKET
  reports:
    - name: daily_sales
      query: "SELECT * FROM analytics.daily_sales"
      s3_prefix: exports/daily_sales
    - name: customer_snapshot
      query: "SELECT * FROM analytics.customers"
      s3_prefix: exports/customer_snapshot
      file_format: xlsx                  # per-report override
      purge_before_upload: true          # clear the folder each run
```

This produces:

- A job named `my_export_job` tagged with `domain=my_export`
- A schedule named `my_export_schedule` honoring `env_id.default_schedule_status`

For multi-line SQL, inline it with YAML block scalars (`query: |`) — or, if the query is long enough to deserve its own file, fall back to the Python form below and load it from `sql/`.

#### COPY INTO mode (YAML)

```yaml
attributes:
  name: big_export
  schedule: "0 4 * * *"
  timezone: America/New_York
  mode: copy_into
  stage: "@analytics.public.s3_exports"   # required for copy_into
  file_format: csv.gz
  reports:
    - name: huge_fact_table
      query: "SELECT * FROM analytics.huge_fact"
      s3_prefix: exports/huge_fact
```

#### Resolving the bucket from an env var

```yaml
bucket: env:MY_EXPORT_BUCKET_VAR
```

### Quick Start — Python

```python
"""Dagster definitions for your S3 export."""

from pathlib import Path

import dagster
from sharkninja.common import env_id
from sharkninja.components import snowflake_to_s3_export_component
from sharkninja.your_project import _constants


def _load_sql(file_name: str) -> str:
    """Loads a SQL query from the sql directory."""
    sql_path = Path(__file__).parent / "sql" / file_name
    return sql_path.read_text(encoding="utf-8")


_reports = [
    snowflake_to_s3_export_component.SnowflakeToS3ReportSpec(
        name="Daily Sales",
        query=_load_sql("daily_sales.sql"),
        s3_prefix="exports/daily_sales",
    ),
    snowflake_to_s3_export_component.SnowflakeToS3ReportSpec(
        name="Customer Snapshot",
        query=_load_sql("customer_snapshot.sql"),
        s3_prefix="exports/customer_snapshot",
        file_format="xlsx",  # override per report
    ),
]

_job = snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
    name=_constants.DOMAIN,
    reports=_reports,
    timezone=_constants.TIMEZONE,
    config=snowflake_to_s3_export_component.S3ExportConfig(
        file_format=_constants.DEFAULT_FILE_FORMAT,  # default for all reports
    ),
)

_schedule = dagster.ScheduleDefinition(
    job=_job,
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(jobs=[_job], schedules=[_schedule])
```

Then register `defs` in `sharkninja/definitions.py` like any other domain.

### Output Files

S3 keys follow this pattern:

```
{env_path}/{s3_prefix}/{slugified_report_name|file_name_prefix}_{YYYYMMDD_HHMMSS}.{ext}
```

`{env_path}` is `prod`, `stg`, or `dev/<user>` (see `sharkninja/common/env_id.py`).

### Configuration Reference

#### `SnowflakeToS3ReportSpec`

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | `str` | Yes | Human-readable name. Used in logs, op names, and as the default file stem. |
| `query` | `str` | Yes | SQL query to execute against Snowflake. |
| `s3_prefix` | `str` | Yes | S3 key prefix (relative to the env-scoped root). |
| `file_format` | `str \| None` | No | Per-report override: `csv`, `csv.gz`, `xlsx`, `txt`. |
| `file_name_prefix` | `str \| None` | No | Override the file name stem (otherwise the slugified `name` is used). |
| `bucket` | `str \| None` | No | Override the destination bucket for this report only. |
| `purge_before_upload` | `bool` | No | When `True`, clear every object under the env-scoped `s3_prefix` before uploading the new file. Stream mode only. Defaults to `False`. |

#### `build_snowflake_to_s3_export_job(...)`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `name` | `str` | — | Base name for the job. Job is `{name}_job`, tagged with `domain={name}`. |
| `reports` | `list[SnowflakeToS3ReportSpec]` | — | Reports to export. Must be non-empty and have unique slugified names. |
| `timezone` | `str` | `"America/New_York"` | Timezone used for the run timestamp. |
| `config` | `S3ExportConfig \| None` | `None` | Job-wide defaults (file format, bucket, mode, stage, chunk size, resource keys). See `S3ExportConfig` below. |

#### `S3ExportConfig`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `file_format` | `str` | `"csv.gz"` | Default format for reports that do not override it. |
| `bucket` | `str \| None` | `None` (→ `NEW_AWS_BUCKET`) | Default destination bucket. Supports `"env:NAME"` indirection. |
| `mode` | `str` | `"stream"` | Default export mode (`stream` or `copy_into`). |
| `stage` | `str \| None` | `None` | Default Snowflake stage used in `copy_into` mode. |
| `single_file` | `bool` | `True` | Whether `copy_into` produces a single file. |
| `chunk_size` | `int` | _export_utils default | Streaming chunk size for `stream` mode. |
| `resource_keys` | `ResourceKeys` | `ResourceKeys()` | Resource keys for `S3Resource` (`new_s3_resource`) and `SnowflakeResource` (`snowflake`). |

### Best Practices

1. **Prefer YAML** — the `defs.yaml` form is the default for new modules. Reach for the Python `build_snowflake_to_s3_export_job` API only when you need to load multi-file SQL, share assets across jobs, or wrap the job in custom retry / sensor logic.
2. **Default to `csv.gz`** — gzip-compressed CSV is the most efficient choice for downstream Snowflake `COPY INTO` loads or large-data delivery.
3. **Switch to `copy_into` for multi-GB exports** — anything where the Dagster worker streaming the result becomes a bottleneck. Pre-provision a Snowflake external stage pointing at the destination bucket and pass it via `stage`.
4. **Use `purge_before_upload: true` for "latest snapshot" folders** — when consumers expect exactly one file in a prefix per day. Always combine with a stable `s3_prefix` so the purge target is deterministic.
5. **Keep SQL in `sql/` for non-trivial queries** — single-line `SELECT * FROM table` is fine inline in YAML; anything longer belongs in a `.sql` file loaded via `Path(__file__).parent / "sql" / file_name`.
6. **Stable `s3_prefix` per report** — consumers will discover historical files by listing the prefix.
7. **Do not redefine S3 / Snowflake resources** — rely on the shared resources in `sharkninja.common.definitions`.
8. **Schedules respect environment** — the YAML-driven component sets `default_status=env_id.default_schedule_status` automatically; do the same when wiring up a schedule yourself.

### Reference Example

See [`sharkninja/kyra/`](../kyra/) for a production deployment that exports a single Snowflake table to a fixed S3 folder daily. (That module uses a custom Python op rather than this component because it needs an execution-date filename, but it follows the same Snowflake-to-S3 streaming pattern.)

