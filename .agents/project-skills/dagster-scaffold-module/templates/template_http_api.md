# Archetype A - HTTP API source

For modules that pull from an external REST/HTTP API, paginate, stage to S3, and load into Snowflake. Exemplars: `claude_analytics` (per-dataset four-asset chain, daily partitions), `gfk` (per-report chains, weekly + monthly), `zoom` (many endpoints, MERGE/COPY).

No reusable component exists for API ingestion, so hand-write the assets. For the Dagster pieces (`DailyPartitionsDefinition`, `build_schedule_from_partitioned_job`, sensors, automation conditions), consult the `dagster-expert` skill references rather than guessing the API.

Read the closest exemplar before writing. Use placeholders below as a starting skeleton; replace every `{{...}}` and complete every `TODO`.

## File set

```
sharkninja/{{module}}/
|-- __init__.py            # empty
|-- _constants.py
|-- _api.py                # HTTP client: auth headers, pagination, retries
|-- assets/
|   |-- __init__.py        # empty
|   |-- {{module}}_assets.py
|-- partitions/
|   |-- __init__.py        # only if daily-partitioned
|-- jobs/
|   |-- __init__.py        # only if you split jobs out (else define in definitions.py)
|-- sql/
|   |-- create_table.sql
|   |-- copy_into_table.sql
|-- definitions.py
```

Drop `partitions/` and `jobs/` for a small single-endpoint module - define the job and schedule directly in `definitions.py` like `verint`.

## `_constants.py`

```python
"""Constants for the {{module}} project."""

from typing import Final

from sharkninja.common import division

# Domain drives the job name prefix and the `domain` tag (see common.utils.define_asset_job).
DOMAIN: Final = division.DomainName("{{module}}")
GROUP_NAME: Final = str(DOMAIN)
SCHEMA_NAME: Final = "{{SCHEMA_NAME}}"

# Snowflake table / stage
{{TABLE_CONST}}: Final = f"{SCHEMA_NAME}.{{TABLE}}"
{{STAGE_CONST}}: Final = f"{SCHEMA_NAME}.{{TABLE}}_STAGE"

# S3 staging prefix
S3_PREFIX: Final = "{{module}}/{{dataset}}"

# API configuration
API_BASE_URL: Final = "{{https://api.example.com}}"
{{ENDPOINT_CONST}}: Final = f"{API_BASE_URL}{{/v1/path}}"
PAGE_SIZE: Final = 1000
DATE_FORMAT: Final = "%Y-%m-%d"

# Partition / schedule
PARTITION_START_DATE: Final = "{{YYYY-MM-DD}}"
TIMEZONE: Final = "America/New_York"
```

Endpoints, page size, and partition start are constants. Do NOT put the API key here - it is read at runtime from an env var by NAME only.

## `_api.py` (client skeleton)

```python
"""{{Source}} API client."""

import logging
import time
from typing import Any, Optional

import requests

from . import _constants

_MAX_RETRIES = 5  # TODO({{module}}): confirm against the API's rate-limit policy


def _request_with_retries(
    url: str,
    headers: dict[str, str],
    params: dict[str, Any],
    logger: logging.Logger,
) -> requests.Response:
    """One GET with retry on 429 / 5xx, honoring Retry-After when present."""
    for attempt in range(_MAX_RETRIES):
        response = requests.get(url, headers=headers, params=params, timeout=60)
        if response.status_code == 429 or response.status_code >= 500:
            retry_after = response.headers.get("Retry-After", "")
            wait = int(retry_after) if retry_after.isdigit() else 2 ** attempt
            logger.warning("Retrying %s in %ss (status %s)", url, wait, response.status_code)
            time.sleep(wait)
            continue
        return response
    return response


def fetch_all(api_key: str, date: str, logger: logging.Logger) -> list[dict[str, Any]]:
    """Paginate {{endpoint}} for a single day and return all rows.

    api_key: the {{Source}} API key, passed in by the asset from an env var.
    """
    # Auth header name comes from the user's answer; common forms below.
    headers = {"{{x-api-key}}": api_key}  # or {"Authorization": f"Bearer {api_key}"}
    rows: list[dict[str, Any]] = []
    page_token: Optional[str] = None
    while True:
        params: dict[str, Any] = {"page_size": _constants.PAGE_SIZE, "date": date}
        if page_token:
            params["page"] = page_token  # TODO({{module}}): match real pagination style
        response = _request_with_retries(
            _constants.{{ENDPOINT_CONST}}, headers, params, logger
        )
        response.raise_for_status()
        body = response.json()
        rows.extend(body.get("data", []))  # TODO({{module}}): real results key
        page_token = body.get("next_page")  # TODO({{module}}): real next-page field
        if not page_token:
            break
    return rows
```

## `assets/{{module}}_assets.py`

```python
"""Dagster assets for the {{module}} pipeline."""

from dagster import AssetExecutionContext, EnvVar, asset
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

from .. import _api, _constants


@asset(group_name=_constants.GROUP_NAME)
def {{module}}_pipeline(
    context: AssetExecutionContext,
    snowflake: SnowflakeResource,
    new_s3_resource: s3.S3Resource,
) -> None:
    """Pull {{Source}} {{dataset}}, stage to S3, COPY INTO Snowflake."""
    # Credential by env var NAME only - the value never appears in source.
    api_key = EnvVar("{{API_KEY_ENV_VAR_NAME}}").get_value()
    date = context.partition_key  # if partitioned; else compute the target day

    rows = _api.fetch_all(api_key, date, context.log)
    context.log.info(
        "Fetched %d rows from %s for partition %s",
        len(rows), _constants.{{ENDPOINT_CONST}}, date,
    )
    # Run partition cleanup (DELETE-by-date or MERGE) before checking `rows`,
    # not after: an empty response can mean the source deleted everything for
    # this date, not "nothing happened". Skipping cleanup on empty rows would
    # leave a prior run's rows in Snowflake while this materialization still
    # reports success. See claude_analytics/sql/delete_by_date.sql.
    # TODO({{module}}): DELETE FROM {{TABLE_CONST}} WHERE date_column = date
    # (or run the MERGE that would otherwise dedupe on load), regardless of
    # whether `rows` is empty.

    if not rows:
        context.log.warning("No rows returned for partition %s - partition cleared", date)
        return

    s3_key = f"{_constants.S3_PREFIX}/{date}/"  # TODO({{module}}): real file naming

    # TODO({{module}}): write rows to local file -> upload to S3 under
    # _constants.S3_PREFIX/<date>/ -> CREATE STAGE -> COPY INTO Snowflake.
    # Mirror claude_analytics/assets/user_activity.py for the four-step chain,
    # or verint/assets/verint_assets.py for the single-asset COPY INTO.
    # After the COPY INTO, log the destination and how many rows actually
    # landed. Snowflake's COPY INTO returns one row per file with that
    # file's own rows_loaded count - NOT cursor.rowcount (that reflects the
    # DML row count, not COPY INTO's per-file result set) and NOT len(rows)
    # (that's what was fetched, not what landed). Sum rows_loaded across
    # files; see apac_supply_chain/resources/new_horizon_load.py
    # ::summarize_copy_results or frontrow/assets/frontrow_ingestion.py
    # ::_copy_summary for the full pattern (dict vs. tuple row shape, and
    # the "0 files processed" case):
    #     context.log.info(
    #         "Loaded %d rows into %s.%s.%s from s3://%s",
    #         rows_loaded, database, _constants.SCHEMA_NAME, {{TABLE_CONST}}, s3_key,
    #     )
```

## `partitions/__init__.py` (only if daily-partitioned)

```python
"""Partition definitions for the {{module}} pipeline."""

from dagster import DailyPartitionsDefinition

from .. import _constants

daily_partitions_def = DailyPartitionsDefinition(
    start_date=_constants.PARTITION_START_DATE,
    timezone=_constants.TIMEZONE,
    end_offset=0,  # TODO({{module}}): set negative offset if the API has a settle lag
)
```

## `definitions.py`

```python
"""Dagster definitions for the {{module}} project."""

from dagster import (
    Definitions,
    build_schedule_from_partitioned_job,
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

# Partitioned: build_schedule_from_partitioned_job(name=..., job=..., hour_of_day=4, minute_of_hour=0, default_status=env_id.default_schedule_status)
# Unpartitioned: ScheduleDefinition(name=..., job=..., cron_schedule="0 6 * * *", execution_timezone=_constants.TIMEZONE, default_status=env_id.default_schedule_status)
{{module}}_schedule = build_schedule_from_partitioned_job(
    name="{{module}}_schedule",
    job={{module}}_job,
    hour_of_day=4,
    minute_of_hour=0,
    default_status=env_id.default_schedule_status,
)

defs = Definitions(
    assets=[*all_assets],
    jobs=[{{module}}_job],
    schedules=[{{module}}_schedule],
)
```

## Notes

- One endpoint -> one asset chain. Multiple datasets/endpoints: replicate the chain per dataset and stagger schedule minutes (claude_analytics uses minute_of_hour 0, 5, 10, 15, 20).
- Loads should be idempotent per partition: DELETE-by-date then COPY INTO, or MERGE. See `claude_analytics/sql/delete_by_date.sql`.
- Reuse `sharkninja.common`: route the Snowflake load through `snowflake.Client` instead of hand-writing `CREATE STAGE` / `COPY INTO`. Use `snowflake.Client(logger, s3_resource, data_set_def, connection).copy_into_table_loaded_time()` so the table's `_loaded_at TIMESTAMP_TZ NOT NULL` column is populated, and include `_loaded_at` in the DDL. Every Snowflake table must have it. This method is on the concrete `Client`, NOT the abstract `BaseClient`; subclass `BaseClient` only when you need custom domain SQL scripts (as `claude_analytics` does, with its own `Client(BaseClient)`). Table DDL must be idempotent: `CREATE TABLE IF NOT EXISTS`, never `CREATE OR REPLACE` (AGENTS.md).
- API key: env var NAME only, read via `EnvVar(...).get_value()` inside the asset. Never a literal.
