"""Dagster assets for the Admitad actions report pipeline."""

import datetime
import pathlib
from typing import cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _api, _constants, _snowflake

_COLUMN_NAME = "action_data"


class ActionsReportConfig(dagster.Config):
    """Date range for the Admitad actions report fetch.

    Dates use the DD.MM.YYYY format. Empty values default to a rolling
    window covering the most recent LOOKBACK_DAYS days. An explicit
    start_date far in the past (for example, "01.01.2010") backfills the
    full history.
    """

    start_date: str = ""
    end_date: str = ""


@dagster.asset(group_name=_constants.GROUP_NAME)
def admitad_access_token(
    context: dagster.AssetExecutionContext,
) -> str:
    """Admitad OAuth2 access token obtained via client credentials."""
    client_id = cast(str, dagster.EnvVar("ADMITAD_CLIENT_ID").get_value())
    client_secret = cast(
        str, dagster.EnvVar("ADMITAD_CLIENT_SECRET").get_value()
    )
    token = _api.get_access_token(client_id, client_secret)
    context.log.info("Obtained Admitad access token")
    return token


@dagster.asset(group_name=_constants.GROUP_NAME)
def admitad_actions_files(
    context: dagster.AssetExecutionContext,
    config: ActionsReportConfig,
    admitad_access_token: str,  # pylint: disable=redefined-outer-name
) -> pathlib.Path:
    """Action report JSON files downloaded from the Admitad API."""
    campaign_id = cast(str, dagster.EnvVar("ADMITAD_CAMPAIGN_ID").get_value())

    start_date, end_date = _resolve_date_range(config)
    context.log.info("Fetching actions from %s to %s", start_date, end_date)
    fetch_config = _api.ActionsFetchConfig(
        access_token=admitad_access_token,
        campaign_id=campaign_id,
        start_date=start_date,
        end_date=end_date,
    )
    output_dir = pathlib.Path(_constants.LOCAL_DIR)
    return _api.fetch_actions_report(
        config=fetch_config,
        logger=context.log,
        output_dir=output_dir,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
)
def admitad_actions_in_s3(  # pylint: disable=redefined-outer-name
    context: dagster.AssetExecutionContext,
    admitad_actions_files: pathlib.Path,
    new_s3_resource: s3.S3Resource,
) -> str:
    """Admitad action report JSON files uploaded to S3."""
    s3_client = new_s3_resource.get_client()
    bucket = cast(str, dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value())
    s3_prefix = _constants.S3_PREFIX

    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=f"{s3_prefix}/")
    for page in pages:
        for obj in page.get("Contents", []):
            s3_client.delete_object(Bucket=bucket, Key=obj["Key"])
    context.log.info("Cleared existing objects at %s", s3_prefix)

    for file in admitad_actions_files.glob("*.json"):
        key = f"{s3_prefix}/{file.name}"
        s3_client.upload_file(str(file), bucket, key)
        context.log.info("Uploaded %s to s3://%s/%s", file, bucket, key)

    return s3_prefix


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
)
def admitad_actions_snowflake_stage(  # pylint: disable=redefined-outer-name
    context: dagster.AssetExecutionContext,
    admitad_actions_in_s3: str,
    snowflake: SnowflakeResource,
) -> tuple[str, str]:
    """Snowflake stage and table for Admitad action reports."""
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_table(_constants.ACTIONS_TABLE, _COLUMN_NAME)
        client.create_stage_from_env_vars(
            admitad_actions_in_s3, _constants.ACTIONS_STAGE
        )
    return _constants.ACTIONS_STAGE, _constants.ACTIONS_TABLE


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
)
def admitad_load_actions_to_snowflake(  # pylint: disable=redefined-outer-name
    context: dagster.AssetExecutionContext,
    admitad_actions_snowflake_stage: tuple[str, str],
    snowflake: SnowflakeResource,
) -> None:
    """Admitad action report data loaded into Snowflake."""
    stage_name, table_name = admitad_actions_snowflake_stage
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.copy_into_table(table_name, stage_name, _COLUMN_NAME)
    context.log.info("Loaded actions into %s", table_name)


def _resolve_date_range(config: ActionsReportConfig) -> tuple[str, str]:
    """Start and end dates for the fetch, in the Admitad date format."""
    today = datetime.date.today()
    default_start = today - datetime.timedelta(days=_constants.LOOKBACK_DAYS)
    start_date = config.start_date or default_start.strftime(
        _constants.DATE_FORMAT
    )
    end_date = config.end_date or today.strftime(_constants.DATE_FORMAT)
    return start_date, end_date
