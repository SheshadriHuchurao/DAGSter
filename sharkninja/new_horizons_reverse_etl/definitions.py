"""Module for dagster definitions."""

from dagster import Definitions, load_assets_from_modules

from .assets import new_horizons_reverse_etl
from .jobs import new_horizons_reverse_etl_job
from .sensors import new_horizons_reverse_etl_sensor

new_horizons_reverse_etl_assets = load_assets_from_modules(
    [new_horizons_reverse_etl]
)
all_jobs = [new_horizons_reverse_etl_job]
all_sensors = [new_horizons_reverse_etl_sensor]

defs = Definitions(
    assets=[*new_horizons_reverse_etl_assets],
    jobs=all_jobs,
    sensors=all_sensors,
)
