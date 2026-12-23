# Archetype C - Snowflake export (S3 and SharePoint)

For modules where Snowflake is the SOURCE: run a query and push the result OUT to S3 or SharePoint. For the outbound SFTP destination, see `template_sftp_export.md` (broken out separately because it uses a different component).

**Before writing anything, prefer an existing component.** This repo ships reusable components that cover most of this archetype, and `sharkninja/components/README.md` states the YAML form is the default for new modules. Only hand-write an asset when the source needs logic the component does not provide.

| Destination | Use | Where |
|-------------|-----|-------|
| S3 | `SnowflakeToS3ExportComponent` (`stream` or `copy_into`) | this template |
| SFTP | `SftpExportComponent` | `template_sftp_export.md` |
| SharePoint | no component yet - hand-write (see `sharepoint_export`) | this template ("SharePoint variant" below) |

Exemplars: `kyra` (hand-rolled S3, needs an execution-date filename), `sharepoint_export` (hand-rolled multi-tab XLSX to SharePoint). For SFTP, `omd_export`.

---

## Option 1 (preferred): S3 export via `defs.yaml`

No Python registration needed - the YAML loader is wired into `sharkninja/definitions.py` through `dagster.load_from_defs_folder`. Create one file:

`sharkninja/defs/{{module}}/defs.yaml`

```yaml
type: sharkninja.components.snowflake_to_s3_export_component.SnowflakeToS3ExportComponent

attributes:
  name: {{module}}
  schedule: "0 6 * * *"          # TODO({{module}}): match the desired cadence
  timezone: America/New_York
  file_format: csv.gz            # csv | csv.gz | xlsx | txt
  bucket: env:{{BUCKET_ENV_VAR}} # optional; omit to use NEW_AWS_BUCKET. env: indirection keeps it out of source
  reports:
    - name: {{report_name}}
      query: "SELECT * FROM {{SCHEMA.SOURCE_TABLE}}"   # inline; use a block scalar (query: |) for multi-line
      s3_prefix: exports/{{report_name}}
      # file_format: xlsx              # optional per-report override
      # purge_before_upload: true      # stream mode only; clears the prefix each run ("latest snapshot")
```

This produces a `{{module}}_job` and a `{{module}}_schedule` (honoring `env_id.default_schedule_status`) automatically.

For multi-GB exports use server-side `copy_into` (CSV / CSV.gz only, requires a pre-provisioned Snowflake external stage):

```yaml
attributes:
  name: {{module}}
  schedule: "0 4 * * *"
  timezone: America/New_York
  mode: copy_into
  stage: "{{@SCHEMA.S3_STAGE}}"   # required for copy_into
  file_format: csv.gz
  reports:
    - name: {{report_name}}
      query: "SELECT * FROM {{SCHEMA.SOURCE_TABLE}}"
      s3_prefix: exports/{{report_name}}
```

Confirm against `sharkninja/components/README.md` for the full `defs.yaml` schema and `dg utils inspect-component sharkninja.components.snowflake_to_s3_export_component.SnowflakeToS3ExportComponent` for the live parameter list.

## Option 1b: S3 export via the Python builder

Use when you need to load multi-file SQL, share assets across jobs, or wrap the job in custom retry/sensor logic. Mirror `sharkninja/components/README.md`'s Python example: `_constants.py` + `sql/*.sql` + a `definitions.py` that calls `snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(...)`, then register `defs` in `sharkninja/definitions.py`.

## Option 1c: SFTP export

Pushing Snowflake query results OUT to an SFTP destination has its own template: `template_sftp_export.md` (uses `SftpExportComponent`, exemplar `omd_export`).

---

## Option 2 (fallback): hand-written asset (kyra shape)

Reach for this ONLY when the component cannot express the requirement. kyra's reason: it keys each daily snapshot by the run's execution date in `America/New_York`, which the component's timestamp scheme does not produce. State the reason in a module docstring or comment, exactly as kyra does.

### File set

```
sharkninja/{{module}}/
|-- __init__.py            # empty
|-- _constants.py
|-- assets/
|   |-- __init__.py        # empty
|   |-- {{export_name}}.py
|-- sql/
|   |-- {{export_name}}.sql
|-- definitions.py
```

### `_constants.py`

```python
"""Constants for the {{module}} export module."""

from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("{{module}}")
GROUP_NAME: Final = str(DOMAIN)
SCHEDULE_CRON: Final = "0 6 * * *"
TIMEZONE: Final = "America/New_York"
BUCKET: Final = "{{sn-prod-...-bucket}}"
S3_PREFIX: Final = "{{export_name}}"
SOURCE_TABLE: Final = "{{PROD.DATA_STORE.SOURCE_TABLE}}"
```

### `sql/{{export_name}}.sql`

```sql
-- TODO({{module}}): the export query. Keep SQL out of the Python source.
SELECT *
FROM {{PROD.DATA_STORE.SOURCE_TABLE}}
```

### `assets/{{export_name}}.py`

```python
"""{{module}} Snowflake-to-S3 export asset.

Hand-written rather than using SnowflakeToS3ExportComponent because
TODO({{module}}): state the reason (e.g. execution-date filename).
"""

import datetime as dt
from pathlib import Path
from typing import Final
from zoneinfo import ZoneInfo

from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants, env_id
from sharkninja.components import _export_utils
from sharkninja.{{module}} import _constants

_FILE_FORMAT: Final = "csv.gz"
_CHUNK_SIZE: Final = _export_utils.DEFAULT_CHUNK_SIZE


@dagster.asset(
    name="{{export_name}}",
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.S3,
    required_resource_keys={"snowflake", "new_s3_resource"},
)
def {{export_name}}(
    context: dagster.AssetExecutionContext,
) -> dagster.MaterializeResult:
    """Daily snapshot of {{SOURCE_TABLE}} to s3://{{BUCKET}}/{env}/{{S3_PREFIX}}/{date}.csv.gz."""
    snowflake_resource: SnowflakeResource = context.resources.snowflake
    s3_resource = context.resources.new_s3_resource
    s3_client = s3_resource.get_client() if hasattr(s3_resource, "get_client") else s3_resource

    run_date = dt.datetime.now(ZoneInfo(_constants.TIMEZONE)).date()
    key = _build_s3_key(run_date)
    query = _load_sql("{{export_name}}.sql")
    context.log.info(
        "Exporting %s for %s to s3://%s/%s", _constants.SOURCE_TABLE, run_date, _constants.BUCKET, key,
    )

    with snowflake_resource.get_connection() as connection:
        with _export_utils.temporary_export_path(_FILE_FORMAT) as tmp_path:
            rows, columns = _export_utils.stream_query_to_file(
                connection=connection, query=query, file_format=_FILE_FORMAT,
                chunk_size=_CHUNK_SIZE, path=tmp_path,
            )
            if rows == 0:
                context.log.warning(
                    "Query against %s returned 0 rows for %s", _constants.SOURCE_TABLE, run_date,
                )
            size_bytes = Path(tmp_path).stat().st_size
            context.log.debug("Wrote %d rows (%d bytes) to %s", rows, size_bytes, tmp_path)
            s3_client.upload_file(
                Filename=tmp_path, Bucket=_constants.BUCKET, Key=key,
                ExtraArgs={"ContentType": _export_utils.content_type_for(_FILE_FORMAT)},
            )
            context.log.info("Uploaded %d rows to s3://%s/%s", rows, _constants.BUCKET, key)

    return dagster.MaterializeResult(metadata={
        "rows": rows, "columns": columns, "bytes": size_bytes,
        "s3_uri": f"s3://{_constants.BUCKET}/{key}", "run_date": run_date.isoformat(),
    })


def _build_s3_key(run_date: dt.date) -> str:
    """Env-scoped S3 key for the daily snapshot."""
    env_prefix = str(env_id.path).strip("/")
    parts = [p for p in (env_prefix, _constants.S3_PREFIX,
                         f"{run_date.isoformat()}.{_FILE_FORMAT}") if p]
    return "/".join(parts)


def _load_sql(file_name: str) -> str:
    """Load a SQL query from the sql/ directory."""
    return (Path(__file__).parent.parent / "sql" / file_name).read_text(encoding="utf-8")
```

### `definitions.py`

```python
"""Dagster definitions for the {{module}} export."""

import dagster
from sharkninja.common import env_id, utils
from sharkninja.{{module}} import _constants
from sharkninja.{{module}}.assets import {{export_name}}

_asset_loader = utils.AssetLoader(_constants.DOMAIN)
_assets = _asset_loader.load({{export_name}})

_{{module}}_job = utils.define_asset_job(
    _constants.DOMAIN, "{{export_name}}", _assets,
)

_{{module}}_schedule = dagster.ScheduleDefinition(
    job=_{{module}}_job,
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    assets=_assets,
    jobs=[_{{module}}_job],
    schedules=[_{{module}}_schedule],
)
```

## SharePoint variant (sharepoint_export shape)

No component exists for SharePoint yet, so hand-write it. Source is several Snowflake views, each a worksheet tab in one `.xlsx`; trigger is usually a sensor that polls Snowflake for a new period and dedupes on a cursor; upload uses `sharkninja.common.share_point`. Confirm the SharePoint site + folder with the user before any write (external destination).

## Notes

- Each run writes one snapshot keyed by run date; a rerun on the same date overwrites the same key (idempotent).
- Registration: `defs.yaml` modules under `sharkninja/defs/` auto-load and need no edit to the root `definitions.py`. Python-builder and hand-written modules under `sharkninja/<module>/` must be imported and merged in `sharkninja/definitions.py`.
- No new credentials: the Snowflake and S3 resources are injected. SFTP credentials are env var NAMES via `EnvVar(...)`. Never write a secret value.
- `SnowflakeToS3ExportComponent` (Option 1 / 1b, the preferred path) already logs the query/stream upload and the COPY INTO destination and result per report (`snowflake_to_s3_export_component.py:411-537`) - no extra logging is needed for a component-based module.
