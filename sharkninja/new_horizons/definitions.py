"""In this module is an object containing New Horizon Dagster definitions."""

from collections.abc import Iterator

import dagster
from sharkninja.common import env_id, sftp, utils
from sharkninja.new_horizons import _constants
from sharkninja.new_horizons.assets import main

_asset_loader = utils.AssetLoader(_constants.NEW_HORIZONS)
_main_assets = _asset_loader.load(main)
# filter out dbt_refresh_trigger asset for the job assets
_job_assets = [
    a
    for a in _main_assets
    if a.get_asset_spec().key != dagster.AssetKey(["dbt_refresh_trigger"])
]
# pylint: disable=assignment-from-no-return
_main_job = dagster.define_asset_job(
    name="new_horizons", selection=_job_assets
)
# pylint: enable=assignment-from-no-return


@dagster.sensor(job=_main_job, default_status=env_id.default_sensor_status)
def new_horizon(sftp_resource: sftp.Resource) -> Iterator[dagster.RunRequest]:
    """Yields a run request as soon as a file is updated on the SFTP server."""
    sftp_client = sftp_resource.get_client()
    partition_keys = _constants.PARTITIONS_DEF.get_partition_keys()
    for pk in partition_keys:
        path_str = str(_constants.BASE_REMOTE_DIR / pk)
        try:
            stat = sftp_client.stat(path_str)
        except FileNotFoundError:
            continue
        assert stat.st_mtime
        rk = f"{pk}:{stat.st_mtime}"
        yield dagster.RunRequest(run_key=rk, partition_key=pk)


defs = dagster.Definitions(
    assets=_main_assets,
    resources={
        "sftp_resource": sftp.Resource(
            host="usftp.sharkninja.com",
            username=dagster.EnvVar("NEW_HORIZONS_SFTP_USER"),
            password=dagster.EnvVar("NEW_HORIZONS_SFTP_PASSWORD"),
        )
    },
    jobs=[_main_job],
    sensors=[new_horizon],
)
