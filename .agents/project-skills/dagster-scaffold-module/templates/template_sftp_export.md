# Outbound SFTP export

For modules where Snowflake is the SOURCE and the result is pushed OUT to an SFTP destination (a partner/vendor drop). This is the outbound sibling of Archetype C (Snowflake export). It is NOT the same as the inbound file-drop archetype (`template_file_drop.md`), where a vendor drops files INTO SFTP/S3 and you ingest them - that direction shares no code with this one.

**Use the existing component.** The repo ships `SftpExportComponent`; do not hand-write SFTP upload logic. Exemplar: `omd_export` (exports several regional reports to a shared SFTP server). Full reference: the "SFTP Export Component" section of `sharkninja/components/README.md`.

The component handles: multiple reports per job (each its own SQL query and remote dir), parallel execution, one consistent timestamp per run, `xlsx` / `csv` output, remote directory creation, and clearing the target directory before upload.

## File set

```
sharkninja/{{module}}/
|-- __init__.py            # empty
|-- _constants.py
|-- assets/
|   |-- __init__.py        # empty (the component builds the job; no asset file needed unless you add one)
|-- sql/
|   |-- {{report_one}}.sql
|   |-- {{report_two}}.sql
|-- definitions.py
```

## `_constants.py`

```python
"""Constants for the {{module}} SFTP export module."""

from typing import Final

DOMAIN: Final = "{{module}}"
SCHEDULE_CRON: Final = "0 7 * * *"     # TODO({{module}}): desired cadence
TIMEZONE: Final = "America/New_York"
DEFAULT_FILE_FORMAT: Final = "xlsx"    # or "csv"
```

## `sql/{{report_one}}.sql`

```sql
-- TODO({{module}}): the export query. Keep SQL out of the Python source.
-- Alias aggregate expressions (e.g. SUM(amount) AS total_amount).
SELECT *
FROM {{SCHEMA.SOURCE_TABLE}}
```

## `definitions.py`

```python
"""Dagster definitions for the {{module}} SFTP export."""

from pathlib import Path

import dagster
from sharkninja.common import env_id, sftp
from sharkninja.components import sftp_export_component
from sharkninja.{{module}} import _constants


def _load_sql(file_name: str) -> str:
    """Loads a SQL query from the sql directory."""
    sql_path = Path(__file__).parent / "sql" / file_name
    return sql_path.read_text(encoding="utf-8")


_reports = [
    sftp_export_component.SftpReportSpec(
        name="{{Report One}}",
        query=_load_sql("{{report_one}}.sql"),
        remote_dir="{{report_one}}",
    ),
    sftp_export_component.SftpReportSpec(
        name="{{Report Two}}",
        query=_load_sql("{{report_two}}.sql"),
        remote_dir="{{report_two}}",
        file_format="csv",  # optional per-report override of the job default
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
            host=dagster.EnvVar("{{MODULE}}_SFTP_HOST"),
            username=dagster.EnvVar("{{MODULE}}_SFTP_USER"),
            password=dagster.EnvVar("{{MODULE}}_SFTP_PASSWORD"),
        ),
    },
)
```

Then register `defs` in `sharkninja/definitions.py` (import + add to the `merge(...)` call), as for any domain module.

## Output files

The component names files `{slugified_report_name}_{YYYYMMDD_HHMMSS}.{ext}` and uploads each report to its own `remote_dir`. Give every report a distinct `remote_dir` to avoid collisions.

## Notes

- SFTP credentials are referenced by env var NAME only (`host` / `username` / `password` via `dagster.EnvVar(...)`). Never write a host, username, or password literal into source.
- Keep non-trivial SQL in `sql/`; a single-line `SELECT *` may be inlined, anything longer belongs in a `.sql` file.
- Confirm the SFTP host and remote directories with the user before wiring them up - this writes to an external destination, so honor the org rule on confirming output paths.
- For the Snowflake-to-S3 direction (and the SharePoint variant), see `template_snowflake_export.md`.
- `SftpExportComponent` already logs the query per report, remote directory creation/cleanup, and upload start/completion (`sftp_export_component.py:274-330`) - no extra logging is needed for a module built purely on the component.
