"""In this module are sensors looking at the SFTP where USPS files are dropped."""

import json
import os
import re
import stat
from datetime import datetime

from dagster import (
    Config,
    RunConfig,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    sensor,
)
from sharkninja.common import env_id

from ..assets import _common
from ..jobs import usps_triggered_job
from ..partitions import files_dynamic_partition


class SFTPConfig(Config):
    """filepath config"""

    filepath: str


def paramiko_glob(path: str, pattern: str, sftp: _common.Client):
    """Search recursively for files matching a given pattern.

    Parameters:
        path (str): Path to directory on remote machine.
        pattern (str): Python re [0] pattern for filenames.
        sftp (SFTPClient): paramiko SFTPClient.

    [0] https://docs.python.org/2/library/re.html

    """
    p = re.compile(pattern)
    root = sftp.listdir(path)
    file_list = []

    # Loop over all entries in given path...
    for f in (os.path.join(path, entry) for entry in root):
        f_stat = sftp.stat(f)
        # ... if it is a directory call paramiko_glob recursively.
        if stat.S_ISDIR(f_stat.st_mode):
            file_list += paramiko_glob(f, pattern, sftp)
        # ... if it is a file, check the name pattern and append it to file_list.q
        elif p.search(f):
            file_list.append(f)
    return file_list


@sensor(
    job=usps_triggered_job,
    default_status=env_id.default_sensor_status,
    minimum_interval_seconds=180,
)
def usps_sftp_sensor(
    context: SensorEvaluationContext, usps_sftp_client: _common.Client
):
    """Sensor looking at USPS SFTP for files needed to download"""

    previous_state = json.loads(context.cursor) if context.cursor else {}
    current_state = {}
    runs_to_request = []
    partition_list = []

    file_list = paramiko_glob(
        "USPS/", "(DETEXTRO)|(eVSRecon)|(eVSPayment)", usps_sftp_client
    )
    context.log.info(f"Files in SFTP:\n{file_list}")
    ts_now = datetime.now().strftime("%d/%m/%Y, %H:%M:%S")
    for f in file_list:
        current_state[f] = {"timestamp": ts_now}
        part_key = str(os.path.basename(f))
        if f not in previous_state:
            partition_list.append(part_key)
            runs_to_request.append(
                RunRequest(
                    run_key=f"usps_trigger_{f}",
                    run_config=RunConfig(
                        ops={"sftp_download": SFTPConfig(filepath=f)}
                    ),
                    partition_key=part_key,
                )
            )

    return SensorResult(
        run_requests=runs_to_request,
        cursor=json.dumps(current_state),
        dynamic_partitions_requests=[
            files_dynamic_partition.build_add_request(partition_list)
        ],
    )
