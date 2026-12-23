from typing import Optional

import boto3
import paramiko
import snowflake.connector
from botocore.exceptions import ClientError

from dagster import (
    AssetExecutionContext,
    DagsterRunStatus,
    EnvVar,
    SensorEvaluationContext,
    SkipReason,
)
from dagster._core.storage.dagster_run import RunsFilter

from ..constants import _BUCKET, _RETAILERS, _SFTP_FOLDER, _SNOWFLAKE_DATABASE


def _connect_to_sftp(
    context: AssetExecutionContext,
):
    """Connects to the SPS SFTP server using credentials from the context."""
    context.log.info("Connecting to SPS SFTP server...")
    try:
        sftp_client = context.resources.sps_sftp.get_client()
    except Exception as e:
        context.log.error(f"Failed to connect to SPS SFTP server: {e}")
        raise
    return sftp_client


def _get_sftp_files(
    context: AssetExecutionContext | SensorEvaluationContext,
    sftp_client,
    folder: str = _SFTP_FOLDER,
    filter_retailers: bool = True,
):
    """
    Retrieves a list of available files from the SPS SFTP server,
    optionally filtering by retailer names.
    """
    context.log.info("Retrieving files from SPS SFTP server...")
    try:
        files = sftp_client.listdir(folder)
    except Exception as e:
        context.log.error(f"Error listing SFTP directory {folder}: {e}")
        raise
    if filter_retailers:
        files = [
            f for f in files if any(retailer in f for retailer in _RETAILERS)
        ]
        context.log.info(
            f"Retrieved {len(files)} files after filtering by retailers."
        )
    return files


def _filter_filenames(
    context: AssetExecutionContext,
    files: list[str],
    file_type: str,
    extended: bool = False,
    retailer: Optional[str] = None,
):
    context.log.info(
        f"Filtering files for file type '{file_type}' with extended={extended}..."
    )
    filtered_files = [f for f in files if "MANIFEST" not in f.upper()]
    filtered_files = [
        f for f in filtered_files if file_type.upper() in f.upper()
    ]
    filtered_files = [
        f for f in filtered_files if f.lower().endswith(".csv.gz")
    ]

    if not extended:
        filtered_files = [
            f for f in filtered_files if "EXTENDED" not in f.upper()
        ]
    else:
        filtered_files = [f for f in filtered_files if "EXTENDED" in f.upper()]

    if retailer:
        if retailer == "TargetUSA":
            filtered_files = [
                f
                for f in filtered_files
                if retailer in f and "TargetUSADaily" not in f
            ]
        else:
            filtered_files = [f for f in filtered_files if retailer in f]
    context.log.info(
        f"Files remaining after filtering: {len(filtered_files)}."
    )
    return filtered_files


def _transfer_sftp_file_to_s3(
    context: AssetExecutionContext,
    sftp_client,
    filename: str,
    file_pos_type: str,
    extended: bool = False,
    s3_prefix: str = "sps",
    retailer: Optional[str] = None,
):
    s3 = context.resources.new_s3_resource
    bucket = _BUCKET
    sftp_path = f"{_SFTP_FOLDER}/{filename}"
    if extended:
        file_pos_type = f"{file_pos_type}_EXTENDED/{retailer}"
    s3_key = f"{s3_prefix}/{file_pos_type}/{filename}"

    context.log.info(f"Transferring file '{filename}' from SFTP to S3...")

    try:
        with sftp_client.open(sftp_path, "rb") as sftp_file:
            s3.upload_fileobj(sftp_file, bucket, s3_key)
            context.log.info(f"Uploaded to S3: s3://{bucket}/{s3_key}.")
    except Exception as e:
        context.log.error(f"Failed to transfer file '{filename}': {e}")
        raise


def _check_s3_file_exists(
    context: AssetExecutionContext,
    filename: str,
    file_pos_type: str,
    extended: bool = False,
    s3_prefix: str = "sps",
    retailer: Optional[str] = None,
):
    """
    Checks whether a file already exists in S3 with the expected key structure.
    """
    s3 = context.resources.new_s3_resource
    bucket = _BUCKET

    if extended:
        file_pos_type = f"{file_pos_type}_EXTENDED/{retailer}"
    s3_key = f"{s3_prefix}/{file_pos_type}/{filename}"

    context.log.debug(f"Checking for file in S3: s3://{bucket}/{s3_key}")

    try:
        s3.get_object(Bucket=bucket, Key=s3_key)
        context.log.info(f"File already exists in S3: s3://{bucket}/{s3_key}")
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            context.log.info(
                f"File does not exist in S3: s3://{bucket}/{s3_key}"
            )
            return False
    except Exception as e:
        context.log.error(f"Error checking for file in S3: {e}")
        raise


def _create_snowflake_stage(
    context: AssetExecutionContext,
    cursor,
    file_pos_type,
    access_key=EnvVar("DAGSTER_AWS_ACCESS_KEY_ID").get_value(),
    secret_key=EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY").get_value(),
    s3_bucket=_BUCKET,
    extended=False,
    retailer=None,
):

    s3 = context.resources.new_s3_resource
    s3_prefix = f"sps/{file_pos_type}"
    if extended:
        s3_prefix = f"{s3_prefix}_EXTENDED/{retailer}"
    context.log.info(
        f"Checking S3 path for files: s3://{s3_bucket}/{s3_prefix}"
    )
    objects = s3.list_objects_v2(Bucket=s3_bucket, Prefix=s3_prefix).get(
        "Contents", None
    )
    context.log.info(f"Objects: {objects}")
    if not objects or len(objects) == 0:
        context.log.info(
            f"No files found in S3 path: s3://{s3_bucket}/{s3_prefix}"
        )
        return False

    stage_path = f"s3://{s3_bucket}/sps/{file_pos_type}"
    if extended:
        stage_path = stage_path + f"_EXTENDED/{retailer}/"
    else:
        stage_path = stage_path + "/"
    context.log.info(f"Stage path: {stage_path}")

    stage_name = file_pos_type
    if extended:
        stage_name = stage_name + f"_EXTENDED_{retailer}"
    create_stage_sql = f"""
    CREATE STAGE IF NOT EXISTS {_SNOWFLAKE_DATABASE}.sps.stg_{stage_name}
    URL = '{stage_path}'
    CREDENTIALS = (AWS_KEY_ID='{access_key}' AWS_SECRET_KEY='{secret_key}')
    DIRECTORY = (ENABLE = true);
    """
    try:
        cursor.execute(create_stage_sql)
        context.log.info(
            f"Stage {stage_name} created successfully in Snowflake."
        )
    except Exception as e:
        context.log.error(f"Error Creating Stage: {e}")
        raise
    return True


def _create_table_if_not_exists(
    context: AssetExecutionContext,
    cursor,
    file_pos_type,
    extended: bool = False,
    retailer=None,
):

    stage_name = file_pos_type
    if extended:
        stage_name = stage_name + f"_EXTENDED_{retailer}"

    context.log.info(f"Creating table if not exists for {stage_name}...")
    header_sql = f"""
    SELECT
        $1 as header
    FROM @{_SNOWFLAKE_DATABASE}.sps.stg_{stage_name}
    LIMIT 1;
    """
    result = cursor.execute(header_sql)
    header = result.fetchone()[0]

    if not header:
        context.log.info(
            f"No header found for {stage_name}, skipping table creation."
        )
        raise Exception(f"No header found.")

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {_SNOWFLAKE_DATABASE}.sps.{stage_name} (
        {", ".join(f'{col} STRING' for col in header.split('|'))},
        filename STRING,
        _loaded_at TIMESTAMP_LTZ
    );
    """

    context.log.info(f"Creating table if not exists: sps.{stage_name}")
    context.log.info(f"Create SQL:\n {create_sql.strip()}")

    cursor.execute(create_sql)


def _get_table_column_count(
    context: AssetExecutionContext,
    cursor,
    file_pos_type,
    extended: bool = False,
    retailer=None,
):
    table_name = file_pos_type
    if extended:
        table_name = f"{table_name}_EXTENDED_{retailer}"

    count_sql = f"""
        select 
            count(*)
        from {_SNOWFLAKE_DATABASE}.information_schema.columns
        where table_schema = 'SPS'
        and table_name = '{table_name.upper()}'
        and table_catalog = '{_SNOWFLAKE_DATABASE}'
        and column_name not in ('FILENAME', '_LOADED_AT')
    """
    try:
        cursor.execute(count_sql)
        count = cursor.fetchone()[0]
        context.log.info(f"Table {table_name} has {count} columns.")
        return count
    except Exception as e:
        context.log.error(f"Error counting columns in table {table_name}: {e}")
        raise


def _copy_into_snowflake_with_filename_and_date(
    context: AssetExecutionContext,
    cursor,
    file_pos_type,
    extended: bool = False,
    retailer=None,
):

    table_name = file_pos_type
    if extended:
        table_name = f"{table_name}_EXTENDED_{retailer}"

    column_count = _get_table_column_count(
        context=context,
        cursor=cursor,
        file_pos_type=file_pos_type,
        extended=extended,
        retailer=retailer,
    )

    copy_columns = ", ".join(f"${i}" for i in range(1, column_count + 1))

    copy_sql = f"""
        COPY INTO "{_SNOWFLAKE_DATABASE}"."SPS"."{table_name.upper()}"
        FROM (
            SELECT 
            {copy_columns}, 
            metadata$filename as filename, 
            current_timestamp() as _loaded_at
            FROM '@"{_SNOWFLAKE_DATABASE}"."SPS"."STG_{table_name.upper()}"'
        )
        FILE_FORMAT = (
            TYPE=CSV,
            SKIP_HEADER=1,
            FIELD_DELIMITER='|',
            TRIM_SPACE=TRUE,
            REPLACE_INVALID_CHARACTERS=TRUE,
            DATE_FORMAT=AUTO,
            TIME_FORMAT=AUTO,
            TIMESTAMP_FORMAT=AUTO
        )
        ON_ERROR=ABORT_STATEMENT
    """
    try:
        context.log.info(f"Executing copy SQL:\n{copy_sql.strip()}")
        cursor.execute(copy_sql)
        context.log.info(
            f"Data copied successfully into {table_name} from stg_{table_name}."
        )
        cursor.close()
    except Exception as e:
        context.log.error(f"Error copying data into Snowflake: {e}")
        raise


def _delete_rogue_files_from_s3(
    context: AssetExecutionContext,
):
    s3 = context.resources.new_s3_resource
    bucket = _BUCKET
    context.log.info("Deleting mis-formatted files from S3...")
    try:
        s3.delete_object(
            Bucket=bucket,
            Key="sps/ACTIVITY/SharkninjaOperatingLLC-DicksSportingGoods-ACTIVITY-202507130201346638-2872497.csv.gz",
        )
        s3.delete_object(
            Bucket=bucket,
            Key="sps/ACTIVITY/SharkninjaOperatingLLC-TargetUSA-ACTIVITY-202507100627585702-2867448.csv.gz",
        )
        context.log.info("Rogue files deleted successfully.")
    except Exception as e:
        context.log.error(f"Error deleting rogue files from S3: {e}")
        raise


def _skip_if_currently_running(context, job_name):
    """
    Helper function to skip the job if it is currently running.
    """
    active_runs = context.instance.get_runs(
        filters=RunsFilter(
            job_name=job_name,
            statuses=[
                DagsterRunStatus.STARTED,
                DagsterRunStatus.QUEUED,
                DagsterRunStatus.STARTING,
            ],
        ),
    )

    if active_runs:
        return SkipReason(
            f"Job {job_name} is currently running. Skipping execution."
        )

    return None
