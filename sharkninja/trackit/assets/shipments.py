"""Dagster assets for the TrackIT active-shipments pipeline."""

import datetime
import gzip
from typing import cast
from zoneinfo import ZoneInfo

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _api, _constants, _snowflake


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
)
def trackit_shipments_to_s3(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
) -> tuple[str, int]:
    """The full allActiveShipments payload, downloaded from the TrackIT API and
    archived to S3 as a gzipped, date-partitioned, timestamp-versioned raw JSON
    file (``trackit/all_active_shipments/dt=YYYY-MM-DD/all_active_shipments_<ts>.json.gz``),
    paired with its shipment record count.

    Download and upload happen in one step (no cross-step local file), and each
    run writes its own timestamped object under the day partition so history is
    preserved; re-running a day adds another file rather than overwriting the
    previous one.
    """
    api_key = cast(str, dagster.EnvVar(_constants.API_KEY_ENV_VAR).get_value())
    if not api_key:
        raise ValueError(
            f"Environment variable {_constants.API_KEY_ENV_VAR} is not set."
        )

    raw, record_count = _api.fetch_all_active_shipments(api_key, context.log)
    if record_count == 0:
        raise ValueError(
            "TrackIT returned 0 active shipments. Refusing to proceed so the "
            "downstream full-snapshot overwrite does not replace the existing "
            "table with an empty result. Re-run once the API returns data, or "
            "materialize the load assets manually if an empty snapshot is "
            "genuinely expected."
        )

    run_dt = datetime.datetime.now(ZoneInfo(_constants.TIMEZONE))
    compressed = gzip.compress(raw)
    bucket = cast(str, dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value())
    key = _constants.s3_key(run_dt)
    new_s3_resource.get_client().put_object(
        Bucket=bucket, Key=key, Body=compressed
    )
    context.log.info(
        "Uploaded %s records to s3://%s/%s (%s bytes gzip, %s raw)",
        record_count,
        bucket,
        key,
        len(compressed),
        len(raw),
    )
    context.add_output_metadata(
        {
            "record_count": record_count,
            "s3_key": key,
            "raw_bytes": len(raw),
            "gzip_bytes": len(compressed),
        }
    )
    return _constants.stage_relative_path(run_dt), record_count


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
)
def trackit_shipments_snowflake_stage(
    context: dagster.AssetExecutionContext,
    trackit_shipments_to_s3: tuple[  # pylint: disable=redefined-outer-name
        str, int
    ],
    snowflake: SnowflakeResource,
) -> tuple[str, int]:
    """The Snowflake schema, typed table, transient staging table, and external
    stage backing the TrackIT snapshot, ensured to exist; passes through the
    day's staged file path and record count.
    """
    file_path, record_count = trackit_shipments_to_s3
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_tables()
        client.create_stage_from_env_vars(
            _constants.S3_PREFIX, _constants.SHIPMENTS_STAGE
        )
    context.log.info(
        "Ensured table %s (+ staging) and stage %s",
        _constants.SHIPMENTS_TABLE,
        _constants.SHIPMENTS_STAGE,
    )
    return file_path, record_count


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
)
def trackit_load_shipments_to_snowflake(
    context: dagster.AssetExecutionContext,
    trackit_shipments_snowflake_stage: tuple[  # pylint: disable=redefined-outer-name
        str, int
    ],
    snowflake: SnowflakeResource,
) -> dagster.MaterializeResult:
    """The TrackIT active-shipments snapshot loaded into
    ``TRACKIT.TRACKIT_SHIPMENTS`` as a full daily overwrite (atomic staging
    swap), with each source field mapped to a typed column and the original
    record retained in ``_raw``. The loaded row count is asserted against the
    source record count.
    """
    file_path, expected_count = trackit_shipments_snowflake_stage
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.load_staging(file_path)
        staged_count = client.count_staging_rows()
        # Validate BEFORE swapping so a bad load leaves the live table intact.
        if staged_count != expected_count:
            raise ValueError(
                f"Row count mismatch staging {_constants.SHIPMENTS_TABLE}: "
                f"staged {staged_count} rows but the TrackIT API returned "
                f"{expected_count} shipments. The live table was left "
                "unchanged; investigate the staged file before reloading."
            )
        client.swap_into_table()
        row_count = client.count_rows()
    context.log.info(
        "Loaded %s rows into %s (matches source count)",
        row_count,
        _constants.SHIPMENTS_TABLE,
    )
    return dagster.MaterializeResult(
        metadata={
            "row_count": row_count,
            "source_record_count": expected_count,
        }
    )
