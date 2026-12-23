"""In this module is an object containing Manning Gottlieb Dagster definitions."""

from datetime import datetime

from dagster_aws import s3
from dagster_aws.s3.sensor import get_objects

import dagster as dg
from sharkninja.common import env_id
from sharkninja.common.constants import FIFTEEN_MINUTES, SFTP_S3_BUCKET
from sharkninja.sftp_us_east_1 import _constants
from sharkninja.sftp_us_east_1.assets.main import sftp_us_east_1_assets

# pylint: disable=assignment-from-no-return
sftp_us_east_1_job = dg.define_asset_job(
    name="sftp_us_east_1_job", selection=[sftp_us_east_1_assets]
)
# pylint: enable=assignment-from-no-return


@dg.sensor(
    job=sftp_us_east_1_job,
    default_status=env_id.default_sensor_status,
    minimum_interval_seconds=FIFTEEN_MINUTES,
)
def manning_gottlieb_sensor(
    context, new_s3_resource: s3.S3Resource
) -> dg.SensorResult | dg.SkipReason:
    """
    Yields a run request as soon as a file is updated in the S3 bucket.
    """
    s3_client = new_s3_resource.get_client()

    manning_gottlieb_config = [
        config
        for config in _constants.VENDOR_CONFIGS
        if config["vendor"] == "manning_gottlieb"
    ]

    # it is a string, but pylint is complaining, I assume because
    # it COULD be any object.
    mg_prefix = str(manning_gottlieb_config[0]["prefix"])

    # use client to list objects

    new_s3_keys = get_objects(
        bucket=SFTP_S3_BUCKET,
        since_key=context.cursor,
        client=s3_client,
        prefix=mg_prefix,
    )

    if not new_s3_keys:
        return dg.SkipReason(
            f"No new s3 files found in bucket {SFTP_S3_BUCKET}."
        )

    run_request = dg.RunRequest(
        run_key=f"s3_file_processing_{datetime.now()}",
    )

    # Update the cursor to the last processed S3 key
    context.update_cursor(new_s3_keys[-1]["Key"])

    return dg.SensorResult(
        run_requests=[run_request],
    )


defs = dg.Definitions(
    assets=[sftp_us_east_1_assets],
    jobs=[sftp_us_east_1_job],
    sensors=[manning_gottlieb_sensor],
)
