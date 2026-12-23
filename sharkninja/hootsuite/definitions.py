from dagster import (
    Definitions,
    ScheduleDefinition,
    load_assets_from_package_module,
)
from sharkninja.hootsuite.assets.get_accounts import hootsuite_ingest_job

from . import assets as project_assets
from . import constants

all_assets = load_assets_from_package_module(
    project_assets, group_name=constants.GROUP_NAME
)

defs = Definitions(
    jobs=[hootsuite_ingest_job],
    schedules=[
        ScheduleDefinition(
            name="hootsuite_ingest_job_schedule",
            job_name="hootsuite_ingest_job",
            cron_schedule="0 12 * * *",
        ),
    ],
)
