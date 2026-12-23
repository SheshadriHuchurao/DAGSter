"""In this module is an object containing PLM Dagster definitions."""

import pathlib
import re
from collections.abc import Iterator

import dagster
from sharkninja.common import asset_config, env_id, sftp, utils
from sharkninja.plm import _constants
from sharkninja.plm.assets import main

_asset_loader = utils.AssetLoader(_constants.PLM)
_main_assets = _asset_loader.load(main)
# pylint: disable=assignment-from-no-return
_main_job = dagster.define_asset_job(name="plm", selection=_main_assets)
# pylint: enable=assignment-from-no-return


@dagster.sensor(
    job=_main_job,
    minimum_interval_seconds=60 * 5,
    default_status=env_id.default_sensor_status,
)
def plm(
    context: dagster.SensorEvaluationContext, plm_sftp_resource: sftp.Resource
) -> Iterator[dagster.RunRequest]:
    """Yields a run request as soon as a file is created on the SFTP server."""
    sftp_client = plm_sftp_resource.get_client()
    partition_keys = _constants.PARTITIONS_DEF.get_partition_keys()
    for pk in partition_keys:
        context.log.info(f'Checking directory "{pk}"')
        path = pathlib.Path("/plm_team") / pk
        sftp_client.chdir(str(path))
        file_names = sorted(sftp_client.listdir())
        if not file_names:
            context.log.warning(f'Directory "{pk}" is empty. Skipping.')
            continue
        for file_name in file_names:
            context.log.debug(f'Found file "{file_name}"')
        last_file_name = file_names[-1]
        context.log.info(f'Last file in directory "{pk}": "{last_file_name}"')
        if not re.fullmatch(pk + r"-\d{4}-\d{2}-\d{2}.csv", last_file_name):
            context.log.warning(
                f'The file name "{last_file_name}" does not match the expected pattern,'
                "so it's being skipped."
            )
        else:
            file_path = path / last_file_name
            file_feed_config = asset_config.FileFeedConfig(
                file_path=str(file_path)
            )
            yield dagster.RunRequest(
                run_key=last_file_name,
                partition_key=pk,
                run_config=dagster.RunConfig(
                    {
                        "plm_local": file_feed_config,
                        "plm_snowflake_table": file_feed_config,
                    }
                ),
            )


defs = dagster.Definitions(
    assets=_main_assets,
    resources={
        "plm_sftp_resource": sftp.Resource(
            host="ftp.sharkninjachina.com",
            username=dagster.EnvVar("PLM_CHINA_FTP_USERNAME"),
            password=dagster.EnvVar("PLM_CHINA_FTP_PASSWORD"),
        )
    },
    jobs=[_main_job],
    sensors=[plm],
)
