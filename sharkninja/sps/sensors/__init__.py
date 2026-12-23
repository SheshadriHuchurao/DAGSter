"""This module contains sensors for the Shark Ninja SPS project."""

import datetime
from collections.abc import Iterator

from dagster import (
    EnvVar,
    RunRequest,
    SensorEvaluationContext,
    SkipReason,
    sensor,
)
from sharkninja.common import env_id

from ..assets import utils
from ..constants import _SFTP_FOLDER
from ..jobs import sps_base_job


@sensor(
    job=sps_base_job,
    name="sps_sftp_sensor",
    minimum_interval_seconds=60 * 30,
    default_status=env_id.default_sensor_status,
    required_resource_keys={"sps_sftp"},
)
def sps_sftp_sensor(
    context: SensorEvaluationContext,
) -> Iterator[RunRequest | SkipReason]:
    """Triggers the SPS jobs when new files appear on the SFTP server."""

    skip_reason = utils._skip_if_currently_running(
        context=context, job_name=sps_base_job.name
    )
    if skip_reason:
        yield skip_reason
        return  # Exit early.

    previously_seen = set(context.cursor.split(",") if context.cursor else [])

    try:
        sftp_client = context.resources.sps_sftp.get_client()
        files = utils._get_sftp_files(
            context=context,
            sftp_client=sftp_client,
            folder=_SFTP_FOLDER,
            filter_retailers=True,
        )
        files = set([f for f in files if "MANIFEST" not in f])
    except Exception as e:
        yield SkipReason(f"Could not connect to or list SFTP files: {e}.")
        return  # Exit early.

    new_files = files - previously_seen
    if not new_files:
        yield SkipReason("No new files found on SFTP server.")
        return  # Exit early.

    context.update_cursor(",".join(files))

    run_key = f"sps_sftp_{int(datetime.datetime.utcnow().timestamp())}"
    yield RunRequest(run_key=run_key)
