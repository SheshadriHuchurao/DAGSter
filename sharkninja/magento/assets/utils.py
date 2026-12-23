import io
import os
from typing import Optional

import boto3
import paramiko
import snowflake.connector
import sqlparse

from dagster import OpExecutionContext
from sharkninja.common import alternative_snowflake


def connect_to_sftp(
    context: OpExecutionContext, hostname, username, password, port=22
):
    try:
        transport = paramiko.Transport((hostname, port))
        transport.connect(username=username, password=password)
        sftp = paramiko.SFTPClient.from_transport(transport)
        context.log.info("Connection established successfully!")
        return sftp
    except Exception as e:
        context.log.info(f"Failed to connect: {e}")
        return None


def create_s3_client(
    context: OpExecutionContext,
    aws_access_key_id=None,
    aws_secret_access_key=None,
):
    try:
        return boto3.client(
            "s3",
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
        )
    except Exception as e:
        context.log.info(f"Error creating S3 client: {e}")
        raise


def connect_to_snowflake(context: OpExecutionContext):
    authentication = alternative_snowflake.get_authentication_arguments()
    try:
        conn = snowflake.connector.connect(
            user=os.getenv("SNOWFLAKE_USER"),
            **authentication,
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            schema=os.getenv("MAGENTO_SCHEMA"),
        )
        context.log.info("Connected to Snowflake successfully!")
        return conn
    except Exception as e:
        context.log.info(f"Failed to connect to Snowflake: {e}")
        return None


def generate_s3_key(group: str, file_name: str, s3_prefix: str) -> str:
    group_prefix = f"{group}_me_sales"
    return f"{s3_prefix}/{group_prefix}/{file_name}"


def determine_group(file_name: str) -> Optional[str]:
    lowered = file_name.lower()
    if "shark" in lowered:
        return "shark"
    elif "ninja" in lowered:
        return "ninja"
    return None


def sync_magento_files_from_sftp_to_s3(
    context: OpExecutionContext,
    sftp,
    s3_client,
    bucket_name: Optional[str],
    s3_prefix: str = "magento",
    sftp_folder: Optional[str] = "Magento",
    group: Optional[str] = None,
):
    if not bucket_name or not sftp_folder:
        raise ValueError("bucket_name and sftp_folder must be provided")
    try:
        context.log.info(f"Clearing S3 folder: {s3_prefix}/")
        response = s3_client.list_objects_v2(
            Bucket=bucket_name, Prefix=f"{s3_prefix}/"
        )
        objects = response.get("Contents")
        if objects:
            for obj in objects:
                s3_client.delete_object(Bucket=bucket_name, Key=obj["Key"])
        context.log.info("S3 folder cleared.")

        files = sftp.listdir(sftp_folder)
        context.log.info(
            f"Found {len(files)} files in SFTP folder '{sftp_folder}'"
        )

        for file_name in files:
            if not file_name.lower().endswith(".csv"):
                context.log.info(f"Skipping non-CSV file: {file_name}")
                continue

            group = determine_group(file_name)
            if not group:
                context.log.warning(f"Skipping unrecognized file: {file_name}")
                continue

            file_path = f"{sftp_folder}/{file_name}"
            target_key = generate_s3_key(group, file_name, s3_prefix)

            with sftp.open(file_path, "rb") as remote_file:
                s3_client.upload_fileobj(remote_file, bucket_name, target_key)

            context.log.info(
                f"Uploaded '{file_name}' → s3://{bucket_name}/{target_key}"
            )

        context.log.info("All Magento files processed and uploaded.")

    except Exception as e:
        context.log.error(f"Sync failed: {e}")


def create_snowflake_table(
    context: OpExecutionContext, conn, sql_file_path: str
):
    try:
        cursor = conn.cursor()
        with open(sql_file_path, "r") as file:
            sql_script = file.read()

        statements = sqlparse.split(sql_script)
        for stmt in statements:
            cleaned = stmt.strip()
            if cleaned:
                cursor.execute(cleaned)
                context.log.info(
                    f"Executed: {cleaned.splitlines()[0].strip()}..."
                )

        conn.commit()
        context.log.info(f"Executed all statements in {sql_file_path}")

    except Exception as e:
        context.log.error(f"Error executing SQL file {sql_file_path}: {e}")
        raise


def create_snowflake_stage(
    context: OpExecutionContext,
    snowflake_connection,
    stage_name,
    s3_bucket,
    s3_path,
    access_key,
    secret_key,
):
    stage_path = f"s3://{s3_bucket}/{s3_path}"
    context.log.info(f"Stage path: {stage_path}")
    create_stage_sql = f"""
    CREATE STAGE IF NOT EXISTS {stage_name}
    URL = '{stage_path}'
    CREDENTIALS = (AWS_KEY_ID='{access_key}' AWS_SECRET_KEY='{secret_key}')
    DIRECTORY = (ENABLE = true);
    """
    cursor = snowflake_connection.cursor()
    try:
        cursor.execute(create_stage_sql)
        context.log.info(
            f"Stage {stage_name} created successfully in Snowflake."
        )
        cursor.close()
    except Exception as e:
        context.log.error(f"Error : {e}")
        raise
    return stage_name


def copy_into_snowflake_with_date(
    context: OpExecutionContext, snowflake_connection, table_name, stage_name
):
    alter_sql = f"""
        ALTER TABLE {table_name}
        ADD COLUMN loaded_at TIMESTAMP_LTZ;
    """
    update_sql = f"""
        UPDATE {table_name}
        SET loaded_at = CURRENT_TIMESTAMP();
    """
    copy_sql = f"""
        COPY INTO {table_name}
        FROM @{stage_name}
        FILE_FORMAT = (TYPE = 'CSV' FIELD_DELIMITER = ',' FIELD_OPTIONALLY_ENCLOSED_BY='"' PARSE_HEADER = true)
        ON_ERROR = 'CONTINUE'
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
    """
    cursor = snowflake_connection.cursor()
    try:
        cursor.execute(copy_sql)
        cursor.execute(alter_sql)
        cursor.execute(update_sql)
        context.log.info(
            f"Data copied successfully into {table_name} from {stage_name} with loaded_at timestamp."
        )
        cursor.close()
    except Exception as e:
        context.log.error(f"Error copying data into Snowflake: {e}")
        raise
