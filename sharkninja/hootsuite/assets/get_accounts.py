from dagster import EnvVar, OpExecutionContext, asset, job

from . import utils

SFTP_CONFIG = {
    "host": EnvVar("HOOTSUITE_SFTP_HOST").get_value(),
    "username": EnvVar("HOOTSUITE_SFTP_USER").get_value(),
    "password": EnvVar("HOOTSUITE_SFTP_PWD").get_value(),
    "base_path": "export",
}

AWS_CONFIG = {
    "access_key": EnvVar("AWS_ACCESS_KEY_ID").get_value(),
    "secret_key": EnvVar("AWS_SECRET_ACCESS_KEY").get_value(),
    "bucket_name": EnvVar("AWS_S3_BUCKET_NAME").get_value(),
}


def get_snowflake_connection(context):
    return utils.connect_to_snowflake(context)


def process_file_type(context: OpExecutionContext, file_type: str):
    sftp = None
    snowflake_conn = None
    try:
        sftp = utils.connect_to_sftp(
            context,
            hostname=SFTP_CONFIG["host"],
            username=SFTP_CONFIG["username"],
            password=SFTP_CONFIG["password"],
        )

        snowflake_conn = get_snowflake_connection(context)

        context.log.info(f"Processing file type: {file_type}")
        utils.download_and_upload_to_s3(
            context,
            sftp=sftp,
            bucket_name=AWS_CONFIG["bucket_name"],
            remote_export_folder=SFTP_CONFIG["base_path"],
            file_type=file_type,
            aws_access_key_id=AWS_CONFIG["access_key"],
            aws_secret_access_key=AWS_CONFIG["secret_key"],
            snowflake_conn=snowflake_conn,
        )

        stage_name = f"{file_type}_stage"
        s3_path = f"hootsuite/{file_type}/"
        utils.create_snowflake_stage(
            context,
            snowflake_connection=snowflake_conn,
            stage_name=stage_name,
            s3_bucket=AWS_CONFIG["bucket_name"],
            s3_path=s3_path,
            access_key=AWS_CONFIG["access_key"],
            secret_key=AWS_CONFIG["secret_key"],
        )

        utils.copy_into_snowflake_with_date(
            context,
            snowflake_connection=snowflake_conn,
            table_name=file_type,
            stage_name=stage_name,
        )

    except Exception as e:
        context.log.error(
            f"An error occurred while processing file type '{file_type}': {e}"
        )
        raise
    finally:
        if sftp:
            sftp.close()
            context.log.info("SFTP connection closed.")
        if snowflake_conn:
            snowflake_conn.close()
            context.log.info("Snowflake connection closed.")


@asset
def facebook_metrics_daily(context: OpExecutionContext):
    process_file_type(context, "facebook_metrics_daily")


@asset
def facebook_connections(context: OpExecutionContext):
    process_file_type(context, "facebook_connections")


@asset
def facebook_content(context: OpExecutionContext):
    process_file_type(context, "facebook_content")


@asset
def facebook_link_entities(context: OpExecutionContext):
    process_file_type(context, "facebook_link_entities")


@asset
def facebook_tags(context: OpExecutionContext):
    process_file_type(context, "facebook_tags")


@asset
def instagram_business_connections(context: OpExecutionContext):
    process_file_type(context, "instagram_business_connections")


@asset
def instagram_business_content(context: OpExecutionContext):
    process_file_type(context, "instagram_business_content")


@asset
def instagram_business_metrics_daily(context: OpExecutionContext):
    process_file_type(context, "instagram_business_metrics_daily")


@asset
def instagram_business_tags(context: OpExecutionContext):
    process_file_type(context, "instagram_business_tags")


@asset
def youtube_connections(context: OpExecutionContext):
    process_file_type(context, "youtube_connections")


@asset
def youtube_content(context: OpExecutionContext):
    process_file_type(context, "youtube_content")


@asset
def youtube_link_entities(context: OpExecutionContext):
    process_file_type(context, "youtube_link_entities")


@asset
def youtube_metrics_daily(context: OpExecutionContext):
    process_file_type(context, "youtube_metrics_daily")


@asset
def youtube_tags(context: OpExecutionContext):
    process_file_type(context, "youtube_tags")


@job
def hootsuite_ingest_job():
    facebook_connections()
    facebook_content()
    facebook_link_entities()
    facebook_metrics_daily()
    facebook_tags()
    instagram_business_connections()
    instagram_business_content()
    instagram_business_metrics_daily()
    instagram_business_tags()
    youtube_connections()
    youtube_content()
    youtube_link_entities()
    youtube_metrics_daily()
    youtube_tags()
