from dagster import (
    Definitions,
    ScheduleDefinition,
    load_assets_from_package_module,
)
from sharkninja.magento.assets.get_sales import magento_ingest_job

from . import assets as project_assets
from . import constants

all_assets = load_assets_from_package_module(
    project_assets, group_name=constants.GROUP_NAME
)

defs = Definitions(
    jobs=[magento_ingest_job],
    schedules=[
        ScheduleDefinition(
            name="magento_ingest_job_schedule",
            job_name="magento_ingest_job",
            cron_schedule="30 7 * * *",
            execution_timezone="Asia/Dubai",
        ),
    ],
)
