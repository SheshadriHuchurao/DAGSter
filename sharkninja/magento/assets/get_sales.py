import os

from dagster import EnvVar, OpExecutionContext, asset, job

from . import utils

SFTP_CONFIG = {
    "host": EnvVar("MAGENTO_SFTP_HOST").get_value(),
    "username": EnvVar("MAGENTO_SFTP_USER").get_value(),
    "password": EnvVar("MAGENTO_SFTP_PWD").get_value(),
    "base_path": "Magento",
}

AWS_CONFIG = {
    "access_key": EnvVar("AWS_ACCESS_KEY_ID").get_value(),
    "secret_key": EnvVar("AWS_SECRET_ACCESS_KEY").get_value(),
    "bucket_name": EnvVar("S3_BUCKET").get_value(),
}


def process_magento_group(context: OpExecutionContext, group: str):
    sftp = None
    snowflake_conn = None
    try:
        # Connect to SFTP
        sftp = utils.connect_to_sftp(
            context,
            hostname=SFTP_CONFIG["host"],
            username=SFTP_CONFIG["username"],
            password=SFTP_CONFIG["password"],
        )

        # Connect to AWS S3
        s3_client = utils.create_s3_client(
            context,
            aws_access_key_id=AWS_CONFIG["access_key"],
            aws_secret_access_key=AWS_CONFIG["secret_key"],
        )

        # Sync files from SFTP to S3
        utils.sync_magento_files_from_sftp_to_s3(
            context,
            sftp=sftp,
            s3_client=s3_client,
            bucket_name=AWS_CONFIG["bucket_name"],
            s3_prefix="magento",
            sftp_folder=SFTP_CONFIG["base_path"],
            group=group,
        )

        # Connect to Snowflake
        snowflake_conn = utils.connect_to_snowflake(context)

        # Create table from SQL
        base_dir = os.path.dirname(__file__)
        sql_file_path = os.path.join(base_dir, "schemas", f"{group}_sales.sql")
        utils.create_snowflake_table(context, snowflake_conn, sql_file_path)

        # Create Snowflake Stage
        stage_name = f"{group}_me_sales_stage"
        s3_path = f"magento/{group}_me_sales/"
        utils.create_snowflake_stage(
            context,
            snowflake_connection=snowflake_conn,
            stage_name=stage_name,
            s3_bucket=AWS_CONFIG["bucket_name"],
            s3_path=s3_path,
            access_key=AWS_CONFIG["access_key"],
            secret_key=AWS_CONFIG["secret_key"],
        )

        # Copy into Snowflake
        utils.copy_into_snowflake_with_date(
            context,
            snowflake_connection=snowflake_conn,
            table_name=f"{group}_sales_me",
            stage_name=stage_name,
        )

    except Exception as e:
        context.log.error(f"Error processing Magento group '{group}': {e}")
        raise

    finally:
        if sftp:
            sftp.close()
            context.log.info("SFTP connection closed.")
        if snowflake_conn:
            snowflake_conn.close()
            context.log.info("Snowflake connection closed.")


# Shark & Ninja assets for loading sales ME data from Magento SFTP to Snowflake
@asset
def shark_me_sales(context: OpExecutionContext):
    process_magento_group(context, "shark")


@asset
def ninja_me_sales(context: OpExecutionContext):
    process_magento_group(context, "ninja")


@job
def magento_ingest_job():
    shark_me_sales()
    ninja_me_sales()
