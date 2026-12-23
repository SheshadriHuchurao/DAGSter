"""Shared SFTP -> S3 -> Snowflake runner for the New Horizons SFTP sources.

The three assets are identical apart from their
:class:`~._constants.SourceSpec`, so the orchestration lives here and each
asset is a one-line call into :func:`run`.
"""

import csv
from datetime import datetime, timezone
from io import StringIO
from typing import cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import sftp

from . import _constants, _sftp, _snowflake


def run(
    context: dagster.AssetExecutionContext,
    spec: _constants.SourceSpec,
    sftp_resource: sftp.Resource,
    new_s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """Fetches one source from SFTP, lands it in S3, loads it to Snowflake."""
    log = context.log

    # 1. SFTP -> DataFrame (in memory, no local disk).
    log.info("[%s] Fetching from SFTP", spec.key)
    data_frame = _sftp.fetch_dataframe(sftp_resource, spec, log)

    # 2. Stamp metadata, normalise headers, upload the CSV to S3.
    loaded_at = datetime.now(timezone.utc)
    data_frame[_constants.INGEST_TIMESTAMP_COLUMN] = loaded_at
    data_frame[_constants.INGEST_JOB_COLUMN] = _constants.INGEST_JOB_VALUE
    data_frame[_constants.LOADED_AT_COLUMN] = loaded_at
    data_frame.columns = data_frame.columns.str.upper().str.replace(" ", "_")

    run_prefix = f"{_constants.S3_PREFIX}/{context.run_id}"
    key = f"{run_prefix}/{spec.s3_object_name}"
    bucket = cast(str, dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value())

    buffer = StringIO()
    data_frame.to_csv(buffer, index=False, quoting=csv.QUOTE_NONNUMERIC)
    new_s3_resource.get_client().put_object(
        Bucket=bucket, Key=key, Body=buffer.getvalue()
    )
    log.info(
        "[%s] Uploaded %d rows to s3://%s/%s",
        spec.key,
        len(data_frame),
        bucket,
        key,
    )

    # 3. Load into Snowflake: create/replace a stage over the run prefix,
    #    ensure the table + columns exist, then load the data.
    data_columns = [
        column
        for column in data_frame.columns
        if column
        not in (
            _constants.INGEST_TIMESTAMP_COLUMN,
            _constants.INGEST_JOB_COLUMN,
            _constants.LOADED_AT_COLUMN.upper(),
        )
    ]
    with snowflake.get_connection() as connection:
        client = _snowflake.Client(log, connection)
        client.set_up()
        client.create_stage_from_env_vars(run_prefix, _constants.STAGE)
        client.ensure_table(spec, data_columns)
        if spec is _constants.WEEKS_OF_SUPPLY:
            client.merge_weeks_of_supply(spec, spec.s3_object_name)
        else:
            client.load(spec, spec.s3_object_name)
    log.info("[%s] Loaded into %s", spec.key, spec.qualified_table())
