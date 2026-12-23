"""Dagster assets for the Haus past performance pipeline. See ``haus.md``."""

import datetime

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants

from .. import _constants, _past_performance_api, _s3, _snowflake


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
)
def haus_past_performance_in_s3(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
) -> str:
    """Past performance of each serving Haus model, as JSON in S3."""
    token = dagster.EnvVar(
        _constants.PAST_PERFORMANCE_TOKEN_ENV_VAR
    ).get_value()
    if not token:
        raise RuntimeError(
            f"{_constants.PAST_PERFORMANCE_TOKEN_ENV_VAR} must be set and non-empty"
        )

    result = _past_performance_api.fetch_past_performance(
        token=token,
        today=datetime.datetime.now(datetime.timezone.utc).date(),
        logger=context.log,
    )
    return _s3.upload_model_snapshot(
        context,
        new_s3_resource,
        _constants.PAST_PERFORMANCE_S3_PREFIX,
        _constants.PAST_PERFORMANCE_FILE_NAME,
        result,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    ins={
        "staged_file_path": dagster.AssetIn(key="haus_past_performance_in_s3")
    },
)
def haus_load_past_performance_to_snowflake(
    context: dagster.AssetExecutionContext,
    staged_file_path: str,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Haus past performance appended to Snowflake, one row per model per run."""
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_past_performance_table()
        client.create_stage_from_env_vars(
            _constants.PAST_PERFORMANCE_S3_PREFIX,
            _constants.PAST_PERFORMANCE_STAGE,
        )
        client.copy_into_past_performance_table(
            _constants.PAST_PERFORMANCE_STAGE, staged_file_path
        )
    context.log.info(
        "Appended Haus past performance snapshot (%s) into %s",
        staged_file_path,
        _constants.PAST_PERFORMANCE_TABLE,
    )
