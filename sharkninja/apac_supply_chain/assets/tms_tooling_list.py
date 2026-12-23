"""TMS Tooling List SFTP assets."""

import datetime

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

from dagster import AssetExecutionContext, asset
from sharkninja.apac_supply_chain import constants
from sharkninja.apac_supply_chain.resources.new_horizon_load import (
    LoadRunParams,
    LoadStageParams,
    run_s3_to_snowflake_stage,
)
from sharkninja.apac_supply_chain.resources.new_horizon_processed import (
    ProcessRunParams,
    ProcessStageParams,
    run_raw_to_processed_stage,
)
from sharkninja.apac_supply_chain.resources.new_horizon_raw import (
    RawRunParams,
    RawStageParams,
    run_sftp_to_s3_raw_stage,
)
from sharkninja.common import sftp


@asset(name="tms_tooling_list_daily_load")
def tms_tooling_list_daily_load(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
    tms_sftp_resource: sftp.Resource,
) -> None:
    """TMS Tooling List workbook from SFTP to Snowflake."""

    config = next(
        (
            item
            for item in constants.TMS_SFTP_INGESTION_CONFIGS
            if item["config_name"] == constants.TMS_TOOLING_LIST_CONFIG_NAME
        ),
        None,
    )
    if config is None:
        raise RuntimeError(
            f"Missing TMS SFTP config: "
            f"{constants.TMS_TOOLING_LIST_CONFIG_NAME}"
        )
    date_folder = datetime.datetime.now().strftime("%Y%m%d%H%M%S")

    run_sftp_to_s3_raw_stage(
        RawStageParams(
            context=context,
            s3_resource=s3_resource,
            sftp_resource=tms_sftp_resource,
            cfg=config,
            run=RawRunParams(
                run_type="daily",
                date_folder=date_folder,
            ),
        )
    )
    run_raw_to_processed_stage(
        ProcessStageParams(
            context=context,
            s3_resource=s3_resource,
            cfg=config,
            run=ProcessRunParams(
                run_type="daily",
                date_folder=date_folder,
            ),
        )
    )
    run_s3_to_snowflake_stage(
        LoadStageParams(
            context=context,
            s3_resource=s3_resource,
            snowflake=snowflake,
            cfg=config,
            run=LoadRunParams(
                run_type="daily",
                date_folder=date_folder,
            ),
        )
    )
