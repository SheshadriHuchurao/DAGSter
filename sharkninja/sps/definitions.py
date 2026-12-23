from dagster import Definitions, load_assets_from_modules

from .assets import activity_base as sps_activity_base_module
from .assets import activity_extended as sps_activity_extended_module
from .assets import item_base as sps_item_base_module
from .assets import item_extended as sps_item_extended_module
from .assets import location_base as sps_location_base_module
from .assets import location_extended as sps_location_extended_module
from .jobs import sps_base_job
from .resources import sps_sftp_resource
from .sensors import sps_sftp_sensor

sps_assets = load_assets_from_modules(
    [
        sps_activity_base_module,
        sps_item_base_module,
        sps_location_base_module,
        sps_activity_extended_module,
        sps_item_extended_module,
        sps_location_extended_module,
    ]
)

defs = Definitions(
    assets=[*sps_assets],
    jobs=[sps_base_job],
    sensors=[sps_sftp_sensor],
    resources={
        "sps_sftp": sps_sftp_resource,
    },
)
