"""Dagster definitions for the Horizon Media ingestion pipeline."""

# pylint: disable=assignment-from-no-return

from dagster_aws import s3

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    EnvVar,
    ScheduleDefinition,
    define_asset_job,
)
from sharkninja.common import utils

from . import _constants
from .assets import pipeline

horizon_media_job = define_asset_job(
    name="horizon_spend_file_ingestion_job",
    selection=AssetSelection.keys(
        "load_sninja_flighting_feed_actuals"
    ).upstream(),
)

horizon_media_schedule = ScheduleDefinition(
    name="horizon_media_daily_schedule",
    job=horizon_media_job,
    cron_schedule="30 12 * * *",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)

horizon_s3_resource = s3.S3Resource(
    region_name="us-east-1",
    aws_access_key_id=EnvVar("HORIZON_AWS_ACCESS_KEY"),
    aws_secret_access_key=EnvVar("HORIZON_AWS_SECRET_ACCESS_KEY"),
)


defs = Definitions(
    assets=utils.AssetLoader(_constants.DOMAIN_NAME).load(pipeline),
    jobs=[horizon_media_job],
    schedules=[horizon_media_schedule],
    resources={"horizon_s3_resource": horizon_s3_resource},
)
