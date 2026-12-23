"""Asset for loading New Horizon item file ABC data from SFTP to Snowflake."""

import dagster
from sharkninja.migrated_new_horizon_monthly import (
    base,
    constants,
    monthly_methods,
)


@dagster.asset(group_name="new_horizon_monthly")
def nh_001_itemfile_abc_to_snowflake(
    context: dagster.AssetExecutionContext,
) -> None:
    """New Horizon SKU tier data from SFTP loaded to Snowflake."""
    logger = dagster.get_dagster_logger()
    logger.info("Starting asset: nh_001_itemfile_abc_to_snowflake")

    config_mappings, s3_folder = (
        monthly_methods.load_config_with_snowflake_database(
            source_job=constants.NH_001_ITEMFILE_ABC_SOURCE_JOB,
            logger=logger,
        )
    )
    source_file_posted_at = base.get_sftp_file_posted_timestamp(
        file_path=constants.NH_001_ITEMFILE_ABC_FILE_PATH,
        logger=logger,
    )
    df = base.read_sftp_csv_dataframe(
        file_path=constants.NH_001_ITEMFILE_ABC_FILE_PATH,
        logger=logger,
    )
    df = monthly_methods.prepare_itemfile_dataframe(df, logger)
    df.attrs["source_file_posted_at"] = source_file_posted_at
    df.attrs["source_sftp_file_path"] = constants.NH_001_ITEMFILE_ABC_FILE_PATH
    output_name = base.build_output_name(
        file_prefix=constants.NH_001_ITEMFILE_ABC_SOURCE_JOB,
        logger=logger,
    )
    base.upload_dataframe_to_s3_and_load_to_snowflake(
        df=df,
        s3_folder=s3_folder,
        output_name=output_name,
        config_mappings=config_mappings,
        logger=logger,
    )
    base.add_asset_output_metadata(context, df, config_mappings)
