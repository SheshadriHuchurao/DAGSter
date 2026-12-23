"""In this module is an object which contains Dagster definitions."""

import dagster
from sharkninja.common import env_id, utils
from sharkninja.meli_vendor_performance import _constants
from sharkninja.meli_vendor_performance.assets import vendor_performance

_asset_loader = utils.AssetLoader(_constants.DOMAIN)
_assets = _asset_loader.load(vendor_performance)

_weekly_job = utils.define_asset_job(_constants.DOMAIN, "weekly", _assets)

_weekly_schedule = dagster.build_schedule_from_partitioned_job(
    _weekly_job,
    name=f"{_constants.DOMAIN}_weekly",
    day_of_week=_constants.SCHEDULE_DAY_OF_WEEK,
    hour_of_day=_constants.SCHEDULE_HOUR,
    minute_of_hour=_constants.SCHEDULE_MINUTE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    assets=_assets,
    jobs=[_weekly_job],
    schedules=[_weekly_schedule],
)
