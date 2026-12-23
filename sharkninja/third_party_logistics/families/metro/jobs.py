"""In this module are the Metro jobs, one per report."""

from typing import Union

import dagster
from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants, _sftp_automation
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    assets as metro_assets,
)

# One process, so one SFTP session per run; one job per report, so one
# report's failure cannot fail another.
metro_d2c_cyclecount_migrated_job = utils.define_asset_job(
    _constants.THIRD_PARTY_LOGISTICS,
    metro_constants.D2C_CYCLECOUNT_CONFIG.identifier,
    metro_assets.REPORT_ASSETS[
        metro_constants.D2C_CYCLECOUNT_CONFIG.identifier
    ],
    executor_def=dagster.in_process_executor,
)

metro_rtl_cyclecount_migrated_job = utils.define_asset_job(
    _constants.THIRD_PARTY_LOGISTICS,
    metro_constants.RTL_CYCLECOUNT_CONFIG.identifier,
    metro_assets.REPORT_ASSETS[
        metro_constants.RTL_CYCLECOUNT_CONFIG.identifier
    ],
    executor_def=dagster.in_process_executor,
)

metro_inventory_migrated_job = utils.define_asset_job(
    _constants.THIRD_PARTY_LOGISTICS,
    metro_constants.INVENTORY_CONFIG.identifier,
    metro_assets.REPORT_ASSETS[metro_constants.INVENTORY_CONFIG.identifier],
    executor_def=dagster.in_process_executor,
)


_sftp_automation.register_account_jobs(
    _constants.CAFTP_ACCOUNT,
    [config.identifier for config in metro_constants.CONFIGS],
)


def skip_reason_if_the_account_is_busy(
    context: Union[
        dagster.ScheduleEvaluationContext, dagster.SensorEvaluationContext
    ],
) -> Union[dagster.SkipReason, None]:
    """A skip while any job on the caftp account runs, Metro's or another
    3PL's."""
    return _sftp_automation.skip_reason_if_account_busy(
        context, _constants.CAFTP_ACCOUNT
    )
