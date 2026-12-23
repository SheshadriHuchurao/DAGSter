# Archetype B - File drop (SFTP / S3)

For modules where a partner drops files (CSV / XLSX) into SFTP or an S3 landing bucket, and the pipeline loads them into Snowflake. Exemplars: `verint` (S3 CSV drop, full-replace COPY INTO), `manning_gottlieb_extension` (S3 XLSX, sensor + DLT), `migrated_new_horizon_monthly` (SFTP CSV, append with checkpoint).

Two sub-shapes:

- **B1 - schedule-driven COPY INTO** (verint): a single asset ensures the table + external stage and runs `COPY INTO` over whatever the prefix holds. A `ScheduleDefinition` fires it daily.
- **B2 - sensor-driven** (manning_gottlieb_extension): a sensor polls the prefix and emits a `RunRequest` per new file. Use when files arrive irregularly and each must be processed once.

**Load pattern - ASK the user, do not default.** The DDL is always idempotent (`CREATE TABLE IF NOT EXISTS`, never `CREATE OR REPLACE`); what changes is how rows are loaded:

- **Full-replace snapshot:** `TRUNCATE` then `COPY INTO`. Each drop is a complete snapshot. (Shown in the B1 skeleton below.)
- **Incremental (DELETE-by-key):** `DELETE` the rows for the incoming key (date/file) then `COPY INTO`. Idempotent per key; see `claude_analytics/sql/delete_by_date.sql`.
- **Append-with-checkpoint:** append new files only, tracking already-loaded files in a checkpoint table. See `migrated_new_horizon_monthly`.
- **Upsert (MERGE):** stage rows then `MERGE` on a business key. Use when files carry overlapping/updated records.

The B1 skeleton below implements the full-replace variant; swap the `TRUNCATE` step for `DELETE`/`MERGE`/checkpoint logic per the user's answer.

Read the closest exemplar before writing. Replace every `{{...}}` and complete every `TODO`.

Note: this is INBOUND ingestion. The repo's `SftpExportComponent` is for OUTBOUND Snowflake-to-SFTP export (Archetype C), not for this. No reusable component covers inbound file drops, so hand-write the assets. For the sensor / schedule pieces, consult the `dagster-expert` skill references (basic sensors, schedules).

## File set

```
sharkninja/{{module}}/
|-- __init__.py            # empty
|-- _constants.py
|-- assets/
|   |-- __init__.py        # empty
|   |-- {{module}}_assets.py
|-- definitions.py
```

## `_constants.py`

```python
"""Constants for the {{module}} project."""

from typing import Final

from sharkninja.common import division

# Domain drives the job name prefix and the `domain` tag (see common.utils.define_asset_job).
DOMAIN: Final = division.DomainName("{{module}}")
GROUP_NAME: Final = str(DOMAIN)
TABLE_NAME: Final = "{{table_name}}"

# Source location - ONE of:
S3_BUCKET: Final = "{{sftp-us-east-1-bucket}}"
S3_PREFIX: Final = "{{module}}/{{subpath}}/"
# ...or an SFTP path (see migrated_new_horizon_monthly):
# SFTP_PATH: Final = "/{{vendor}}/Export/{{file}}.csv"

# For XLSX drops (see manning_gottlieb_extension):
# SHEET_NAME: Final = "Data Source"
# HEADER_ROW: Final = 6
# FILE_GLOB: Final = "{{Vendor Export}}-*.xlsx"
```

## B1 - schedule-driven COPY INTO (`assets/{{module}}_assets.py`)

Loosely mirrors `verint/assets/verint_assets.py`, but the table DDL is idempotent per repo rules (AGENTS.md): use `CREATE TABLE IF NOT EXISTS`, NOT `CREATE OR REPLACE`, and `_loaded_at` must be `TIMESTAMP_TZ NOT NULL`. For a full-replace load, ensure the table exists, then `TRUNCATE` it before `COPY INTO` (this keeps the data full-replace without dropping/altering the schema each run). Then create the external stage with the S3 resource's credentials and run `COPY INTO`.

```python
"""Dagster assets for loading {{module}} files into Snowflake."""

from dagster import AssetExecutionContext, EnvVar, asset
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

from .. import _constants

# Idempotent DDL (repo rule): IF NOT EXISTS, and _loaded_at is TIMESTAMP_TZ NOT NULL.
# Schema changes require a separate ALTER TABLE migration, not an edit here.
CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS {table_name} (
    -- TODO({{module}}): real columns. Vendor CSV columns as VARCHAR(16777216).
    raw VARCHAR(16777216),
    _loaded_at TIMESTAMP_TZ NOT NULL,
    file_name VARCHAR(16777216)
)
"""

# Full-replace data semantics without destructive DDL.
TRUNCATE_TABLE = "TRUNCATE TABLE IF EXISTS {table_name}"

CREATE_STAGE = """
CREATE OR REPLACE STAGE {{module}}_stage
    URL = 's3://{bucket}/{prefix}'
    CREDENTIALS = (AWS_KEY_ID = '{aws_key_id}' AWS_SECRET_KEY = '{aws_secret_key}')
"""

COPY_INTO = """
COPY INTO {table_name}
    FROM @{{module}}_stage
    FILE_FORMAT = (TYPE=CSV, PARSE_HEADER=TRUE, FIELD_OPTIONALLY_ENCLOSED_BY='"',
                   TRIM_SPACE=TRUE, EMPTY_FIELD_AS_NULL=TRUE, SKIP_BLANK_LINES=TRUE,
                   REPLACE_INVALID_CHARACTERS=TRUE, ERROR_ON_COLUMN_COUNT_MISMATCH=FALSE)
    MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE
    INCLUDE_METADATA = (file_name = METADATA$FILENAME, _loaded_at = METADATA$FILE_LAST_MODIFIED)
"""


@asset(group_name=_constants.GROUP_NAME)
def {{module}}_pipeline(
    context: AssetExecutionContext,
    snowflake: SnowflakeResource,
    new_s3_resource: s3.S3Resource,
) -> None:
    """Load {{module}} CSVs from S3 into Snowflake (full replace)."""
    context.log.info(
        "Reading %s from s3://%s/%s", _constants.TABLE_NAME,
        _constants.S3_BUCKET, _constants.S3_PREFIX,
    )
    with snowflake.get_connection() as conn:
        cursor = conn.cursor()
        database = EnvVar("SNOWFLAKE_DATABASE").get_value()
        schema = _constants.GROUP_NAME
        warehouse = EnvVar("SNOWFLAKE_WAREHOUSE").get_value()
        cursor.execute(f"USE DATABASE {database}")
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        cursor.execute(f"USE SCHEMA {schema}")
        cursor.execute(f"USE WAREHOUSE {warehouse}")
        cursor.execute(CREATE_TABLE.format(table_name=_constants.TABLE_NAME))
        cursor.execute(TRUNCATE_TABLE.format(table_name=_constants.TABLE_NAME))
        cursor.execute(CREATE_STAGE.format(
            bucket=_constants.S3_BUCKET,
            prefix=_constants.S3_PREFIX,
            aws_key_id=str(new_s3_resource.aws_access_key_id),
            aws_secret_key=str(new_s3_resource.aws_secret_access_key),
        ))
        cursor.execute(COPY_INTO.format(table_name=_constants.TABLE_NAME))
        # Snowflake returns one row per file processed, with the loaded row
        # count in that file's own "rows_loaded" column - NOT cursor.rowcount
        # (that reflects the SELECT/DML row count, not COPY INTO's per-file
        # result set). Sum rows_loaded across files; see
        # apac_supply_chain/resources/new_horizon_load.py::summarize_copy_results
        # or frontrow/assets/frontrow_ingestion.py::_copy_summary for the
        # full pattern (handles the dict vs. tuple row shape and the
        # "0 files processed" case).
        copy_results = cursor.fetchall()
        columns = [c[0].lower() for c in cursor.description]
        rows_loaded = sum(
            int(dict(zip(columns, row)).get("rows_loaded") or 0) for row in copy_results
        )
        conn.commit()
        if rows_loaded == 0:
            context.log.warning(
                "COPY INTO %s.%s.%s loaded 0 rows from s3://%s/%s - check the prefix has files",
                database, schema, _constants.TABLE_NAME,
                _constants.S3_BUCKET, _constants.S3_PREFIX,
            )
        else:
            context.log.info(
                "Loaded %d rows into %s.%s.%s", rows_loaded, database, schema, _constants.TABLE_NAME,
            )
        cursor.close()
```

`SNOWFLAKE_DATABASE` and `SNOWFLAKE_WAREHOUSE` are standard runtime env vars read by NAME - not secrets you collect, and never hardcode a warehouse literal. The AWS credentials come from the injected `new_s3_resource`, never from a literal.

## B1 - `definitions.py`

```python
"""Dagster definitions for the {{module}} project."""

from dagster import (
    Definitions,
    ScheduleDefinition,
    load_assets_from_package_module,
)
from sharkninja.common import env_id, utils

from . import _constants
from . import assets as project_assets

all_assets = load_assets_from_package_module(
    project_assets, group_name=_constants.GROUP_NAME
)

# Use the common helper, NOT dagster.define_asset_job, so the job gets the
# standard domain-prefixed name ("{{module}}_ingest") and the `domain` tag.
{{module}}_job = utils.define_asset_job(
    _constants.DOMAIN,
    "ingest",
    all_assets,
)

{{module}}_schedule = ScheduleDefinition(
    name="{{module}}_daily_schedule",
    job={{module}}_job,
    cron_schedule="0 6 * * *",  # TODO({{module}}): match the drop cadence
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

defs = Definitions(
    assets=[*all_assets],
    jobs=[{{module}}_job],
    schedules=[{{module}}_schedule],
)
```

## B2 - sensor-driven (manning_gottlieb_extension shape)

When files arrive irregularly and each must be processed exactly once, replace the schedule with a sensor that polls the prefix and emits a `RunRequest` keyed by the S3 object key (so the same file is not reprocessed). See `manning_gottlieb_extension/definitions.py` and `assets/main.py`. Note: that exemplar uses a DLT filesystem source for XLSX; reuse it rather than reinventing Excel parsing.

## Notes

- Capture the upstream drop rhythm from the user (weekdays only? expected lag in days?) and leave it as a `TODO` near the schedule. The `dagster-module-docs` skill turns that into a verified "Source File Cadence" section later.
- Load pattern is the user's choice (see "Load pattern" above): full-replace snapshot (TRUNCATE), incremental (DELETE-by-key), append-with-checkpoint, or upsert (MERGE). Do not assume full-replace - ask. Append-with-checkpoint needs a checkpoint table to skip already-loaded files.
- Reuse `sharkninja.common`: prefer `snowflake.Client` over a raw `snowflake.connector` connection and hand-written stage/COPY SQL. Use `snowflake.Client(logger, s3_resource, data_set_def, connection).copy_into_table_loaded_time()` so the table's `_loaded_at TIMESTAMP_TZ NOT NULL` column is populated, and include `_loaded_at` in the DDL. Every Snowflake table must have it. This method is on the concrete `Client`, NOT the abstract `BaseClient` (subclass `BaseClient` only for custom domain SQL). (The B1 skeleton above inlines the SQL for illustration; the common client is preferred for new modules. Note `verint` predates the idempotent-DDL rule and uses `CREATE OR REPLACE` - do NOT copy that; new modules must use `CREATE TABLE IF NOT EXISTS` per AGENTS.md.)
- DDL is idempotent (AGENTS.md): tables use `CREATE TABLE IF NOT EXISTS` and `_loaded_at` is `TIMESTAMP_TZ NOT NULL`. Schema changes go in a separate `ALTER TABLE` migration, never by editing the create script. For full-replace loads, `TRUNCATE` before `COPY INTO` rather than `CREATE OR REPLACE`.
- Never write AWS keys or SFTP passwords as literals. S3 creds come from `new_s3_resource`; SFTP creds come from the common SFTP resource / env var names.
