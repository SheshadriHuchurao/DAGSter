"""Dagster assets for the Haus plan scenarios pipeline. See ``haus.md``."""

import datetime

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants

from .. import _constants, _plans_api, _s3, _snowflake


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
)
def haus_plan_scenarios_in_s3(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
) -> str:
    """Default plan scenario of each serving Haus model, as JSON in S3."""
    token = dagster.EnvVar(_constants.PLANS_TOKEN_ENV_VAR).get_value()
    if not token:
        raise RuntimeError(
            f"{_constants.PLANS_TOKEN_ENV_VAR} environment variable must be set and non-empty"
        )

    result = _plans_api.fetch_plan_scenarios(
        token=token,
        # UTC on purpose: Haus judges "starts in the future" in UTC.
        today=datetime.datetime.now(datetime.timezone.utc).date(),
        logger=context.log,
    )
    return _s3.upload_model_snapshot(
        context,
        new_s3_resource,
        _constants.PLAN_SCENARIOS_S3_PREFIX,
        _constants.PLAN_SCENARIOS_FILE_NAME,
        result,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    ins={"staged_file_path": dagster.AssetIn(key="haus_plan_scenarios_in_s3")},
)
def haus_load_plan_scenarios_to_snowflake(
    context: dagster.AssetExecutionContext,
    staged_file_path: str,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Haus plan scenarios appended to Snowflake, one row per model per run."""
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_plan_scenarios_table()
        client.create_stage_from_env_vars(
            _constants.PLAN_SCENARIOS_S3_PREFIX,
            _constants.PLAN_SCENARIOS_STAGE,
        )
        client.copy_into_plan_scenarios_table(
            _constants.PLAN_SCENARIOS_STAGE, staged_file_path
        )
    context.log.info(
        "Appended Haus plan scenarios snapshot (%s) into %s",
        staged_file_path,
        _constants.PLAN_SCENARIOS_TABLE,
    )
