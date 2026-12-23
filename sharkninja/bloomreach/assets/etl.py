"""Dagster assets for the Bloomreach project."""

# pylint: disable=assignment-from-no-return

from typing import cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

from dagster import (
    AssetExecutionContext,
    AssetSelection,
    EnvVar,
    asset,
    define_asset_job,
)

from .. import constants
from . import utils

AWS_CONFIG = {
    "access_key": cast(str, EnvVar("DAGSTER_AWS_ACCESS_KEY_ID").get_value()),
    "secret_key": cast(
        str, EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY").get_value()
    ),
    "source_bucket": cast(str, EnvVar("BLOOMREACH_BUCKET").get_value()),
}


@asset
def bloomreach_pipeline(
    context: AssetExecutionContext,
    snowflake: SnowflakeResource,
    s3_resource: s3.S3Resource,
) -> None:
    """Load Bloomreach CSV data directly from S3 into Snowflake."""

    with snowflake.get_connection() as snowflake_conn:
        utils.create_snowflake_table(
            context,
            snowflake_conn,
            constants.TABLE_NAME,
        )
        stage = utils.create_snowflake_stage(
            context,
            snowflake_conn,
            s3_resource,
            "bloomreach_stage",
            utils.StageConfig(
                bucket=AWS_CONFIG["source_bucket"],
                path="Email/",
            ),
        )
        utils.copy_into_table(
            context,
            snowflake_conn,
            constants.TABLE_NAME,
            stage,
        )


bloomreach_etl_job = define_asset_job(
    name="bloomreach_etl_job",
    selection=AssetSelection.assets("bloomreach_pipeline"),
)
