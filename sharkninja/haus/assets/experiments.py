"""Dagster assets for the Haus experiments pipeline.

Chain (unpartitioned, runs daily):
  fetch   -> pull the experiment list + each one's detail (in memory)
  in_s3   -> serialize to JSON, upload to S3 under S3_PREFIX/<run-ts>/
  stage   -> create the table / file format and a Snowflake stage over S3_PREFIX
  load    -> APPEND only this run's S3 file into HAUS.EXPERIMENTS

No local disk is used - the JSON goes API -> memory -> S3 -> Snowflake. Each
run writes its own timestamped S3 file, so S3 keeps the full snapshot history
and Snowflake can be rebuilt from S3 if needed (COPY the whole prefix).
One row per experiment per run: ``json_data`` holds the whole experiment object
(list metadata + the detail nested under ``experiment_results``) and
``_loaded_at`` stamps the load time. Every run inserts a fresh snapshot, so
results are tracked over time - order by ``_loaded_at`` per experiment_id to
see how a readout evolved (midpoint -> ptw -> final).
"""

from typing import Any

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _api, _constants, _s3, _snowflake


@dagster.asset(
    group_name=_constants.GROUP_NAME,
)
def haus_experiments_fetch(
    context: dagster.AssetExecutionContext,
) -> list[dict[str, Any]]:
    """Experiments (metadata + nested detail) pulled from the Haus Public API.

    Returned in memory (no local file); the io manager persists it to S3.
    """
    # Credentials by env var NAME only - the values never appear in source
    # and are never logged.
    token_id = dagster.EnvVar(_constants.TOKEN_ID_ENV_VAR).get_value()
    if not token_id:
        raise RuntimeError(
            f"{_constants.TOKEN_ID_ENV_VAR} environment variable must be set and non-empty"
        )
    token_secret = dagster.EnvVar(_constants.TOKEN_SECRET_ENV_VAR).get_value()
    if not token_secret:
        raise RuntimeError(
            f"{_constants.TOKEN_SECRET_ENV_VAR} environment variable must be set and non-empty"
        )

    return _api.fetch_experiments(
        token_id=token_id,
        token_secret=token_secret,
        org_id=_constants.ORG_ID,
        logger=context.log,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
)
def haus_experiments_in_s3(  # pylint: disable=redefined-outer-name
    context: dagster.AssetExecutionContext,
    haus_experiments_fetch: list[dict[str, Any]],
    new_s3_resource: s3.S3Resource,
) -> str:
    """Haus experiments serialized to JSON and uploaded directly to S3.

    Each run writes a timestamped file under S3_PREFIX/<run-ts>/ so S3 retains
    the full history of snapshots - Snowflake can be rebuilt from S3 if its
    data is ever lost. Uploads from memory via upload_fileobj - no local file.
    Returns the file path relative to the stage (``<run-ts>/<file>``) so the
    load step copies only this run's file.
    """
    return _s3.upload_json_snapshot(
        context,
        new_s3_resource,
        _constants.S3_PREFIX,
        _constants.EXPERIMENTS_FILE_NAME,
        haus_experiments_fetch,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    deps=[haus_experiments_in_s3],
)
def haus_experiments_snowflake_stage(
    context: dagster.AssetExecutionContext,
    snowflake: SnowflakeResource,
) -> str:
    """Snowflake table, file format, and stage created for Haus experiments.

    The stage spans the whole S3_PREFIX (all run snapshots); the load step
    targets the single new file. Depends on the upload (via ``deps``) for
    ordering only - the staged file path is not consumed here.
    """
    context.log.debug(
        "Creating %s over prefix %s (latest file %s)",
        _constants.EXPERIMENTS_STAGE,
        _constants.S3_PREFIX,
        haus_experiments_in_s3,
    )
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_table()
        client.create_stage_from_env_vars(
            _constants.S3_PREFIX, _constants.EXPERIMENTS_STAGE
        )
    return _constants.EXPERIMENTS_STAGE


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
)
def haus_load_experiments_to_snowflake(  # pylint: disable=redefined-outer-name
    context: dagster.AssetExecutionContext,
    haus_experiments_snowflake_stage: str,
    haus_experiments_in_s3: str,
    snowflake: SnowflakeResource,
) -> None:
    """Appends only this run's S3 file into Snowflake (keeps S3 history intact)."""
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.copy_into_table(
            haus_experiments_snowflake_stage, haus_experiments_in_s3
        )
    context.log.info(
        "Appended Haus experiments snapshot (%s) into %s",
        haus_experiments_in_s3,
        _constants.EXPERIMENTS_TABLE,
    )
