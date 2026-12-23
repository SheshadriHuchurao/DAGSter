"""In this module are the Motivational jobs, one per report."""

from typing import Union

import dagster
from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants, _sftp_automation
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    assets as motivational_assets,
)


def _report_job(
    identifier: str,
) -> (
    dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
):
    """One report's job, so one report's failure cannot fail the other."""
    return utils.define_asset_job(
        _constants.THIRD_PARTY_LOGISTICS,
        identifier,
        dagster.AssetSelection.assets(
            *[
                asset_key
                for asset in motivational_assets.MOTIVATIONAL_MIGRATED_ASSETS
                for asset_key in asset.keys
                if asset_key.to_user_string().startswith(identifier)
            ]
        ),
        # One process, so one SFTP session per run.
        executor_def=dagster.in_process_executor,
    )


motivational_cyclecount_migrated_job = _report_job(
    motivational_constants.CYCLECOUNT_CONFIG.identifier
)

motivational_inventory_migrated_job = _report_job(
    motivational_constants.INVENTORY_CONFIG.identifier
)


_sftp_automation.register_account_jobs(
    _constants.CAFTP_ACCOUNT,
    [config.identifier for config in motivational_constants.CONFIGS],
)


def skip_reason_if_either_report_runs(
    context: Union[
        dagster.ScheduleEvaluationContext, dagster.SensorEvaluationContext
    ],
) -> Union[dagster.SkipReason, None]:
    """A skip while any job on the caftp account runs, Motivational's or
    another 3PL's."""
    return _sftp_automation.skip_reason_if_account_busy(
        context, _constants.CAFTP_ACCOUNT
    )
