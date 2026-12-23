from typing import Optional

from dagster import AssetExecutionContext

from . import utils


def sps_pos_files_sftp_to_s3(
    context: AssetExecutionContext,
    file_pos_type: str,
    extended: bool = False,
    retailer: Optional[str] = None,
):
    """
    This function transfers files from SPS's SFTP server to S3.
    """

    sftp_client = utils._connect_to_sftp(context)
    files = utils._get_sftp_files(context, sftp_client)
    candidate_files = utils._filter_filenames(
        context=context,
        files=files,
        file_type=file_pos_type,
        extended=extended,
        retailer=retailer,
    )

    if not candidate_files:
        context.log.info("No files to process; exiting.")
        return None

    for file in candidate_files:
        context.log.info(f"Processing file: {file}...")

        if utils._check_s3_file_exists(
            context=context,
            filename=file,
            file_pos_type=file_pos_type,
            extended=extended,
            retailer=retailer,
        ):
            context.log.info(
                f"File {file} already exists in S3; skipping further processing."
            )
        else:
            # context.log.info(f"Transferring file {file} from SFTP to S3...")
            utils._transfer_sftp_file_to_s3(
                context=context,
                sftp_client=sftp_client,
                filename=file,
                file_pos_type=file_pos_type,
                extended=extended,
                retailer=retailer,
            )

    utils._delete_rogue_files_from_s3(context=context)

    return None


def sps_pos_files_s3_to_snowflake(
    context: AssetExecutionContext,
    file_pos_type: str,
    extended: bool = False,
    retailer: Optional[str] = None,
):
    with context.resources.snowflake.get_connection() as conn:
        cursor = conn.cursor()

        context.log.info(
            f"Creating Snowflake stage if none exists for file type '{file_pos_type}' with extended={extended}..."
        )
        stage = utils._create_snowflake_stage(
            context=context,
            cursor=cursor,
            file_pos_type=file_pos_type,
            extended=extended,
            retailer=retailer,
        )

        if stage:
            utils._create_table_if_not_exists(
                context=context,
                cursor=cursor,
                file_pos_type=file_pos_type,
                extended=extended,
                retailer=retailer,
            )

            utils._copy_into_snowflake_with_filename_and_date(
                context=context,
                cursor=cursor,
                file_pos_type=file_pos_type,
                extended=extended,
                retailer=retailer,
            )
        else:
            context.log.info(f"No files found for stage. Exiting early.")
