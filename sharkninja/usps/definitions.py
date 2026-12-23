"""In this module is an object which contains shared Dagster definitions."""

from dagster_aws import s3

from dagster import Definitions, EnvVar, load_assets_from_modules

from .assets import _common, sftp_files
from .jobs import usps_triggered_job
from .sensors import usps_sftp_sensor

usps_assets = load_assets_from_modules([sftp_files])

_us_s3_resource = s3.S3Resource(
    region_name="us-east-2",
    aws_access_key_id=EnvVar("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=EnvVar("AWS_SECRET_ACCESS_KEY"),
)

defs = Definitions(
    assets=[*usps_assets],
    resources={
        "usps_sftp_client": _common.Client(
            host=EnvVar("USPS_SFTP_SERVER"),
            username=EnvVar("USPS_SFTP_CREDENTIAL_2_USERNAME"),
            password=EnvVar("USPS_SFTP_CREDENTIAL_2_PASSWORD"),
        ),
        "us_s3_resource": _us_s3_resource,
    },
    jobs=[usps_triggered_job],
    sensors=[usps_sftp_sensor],
)
