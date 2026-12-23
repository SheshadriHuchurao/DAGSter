"""Dagster definitions for the SharePoint export module."""

import dagster
from sharkninja.common import env_id, share_point, utils
from sharkninja.sharepoint_export import _constants, sensors
from sharkninja.sharepoint_export.assets import consensus_snapshot, live

_asset_loader = utils.AssetLoader(_constants.DOMAIN)
_consensus_snapshot_assets = _asset_loader.load(consensus_snapshot)

_consensus_snapshot_job = utils.define_asset_job(
    _constants.DOMAIN,
    "consensus_snapshot",
    _consensus_snapshot_assets,
)

_live_assets = _asset_loader.load(live)
_live_job = utils.define_asset_job(
    _constants.DOMAIN,
    "live",
    _live_assets,
)
_live_schedule = dagster.ScheduleDefinition(
    name=f"{_constants.DOMAIN}_live",
    job=_live_job,
    cron_schedule="0 * * * *",
    default_status=env_id.default_schedule_status,
)

_consensus_snapshot_sensor = sensors.build_consensus_snapshot_sensor(
    _consensus_snapshot_job,
)

defs = dagster.Definitions(
    assets=[*_consensus_snapshot_assets, *_live_assets],
    jobs=[_consensus_snapshot_job, _live_job],
    sensors=[_consensus_snapshot_sensor],
    schedules=[_live_schedule],
    resources={
        "sharepoint_export_resource": share_point.Resource(
            tenant_id=dagster.EnvVar("SFO_EXPORT_SHAREPOINT_TENANT_ID"),
            client_id=dagster.EnvVar("SFO_EXPORT_SHAREPOINT_CLIENT_ID"),
            client_secret=dagster.EnvVar(
                "SFO_EXPORT_SHAREPOINT_CLIENT_SECRET"
            ),
        ),
    },
)
