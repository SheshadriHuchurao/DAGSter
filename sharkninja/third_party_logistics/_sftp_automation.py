"""In this module is the sensor and schedule logic the SFTP families share."""

from collections.abc import Callable, Iterable, Sequence
from typing import Final, Union

import dagster
from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants

# Filled as each family's jobs module loads, so families on one account share
# a guard without importing one another.
_ACCOUNT_JOBS: dict[str, list[str]] = {}

# Dagster stores a request's run key under this tag.
RUN_KEY_TAG: Final = "dagster/run_key"


def sensor_result(
    context: dagster.SensorEvaluationContext,
    identifier: str,
    partition_keys: Sequence[str],
    run_key_suffix: Union[Callable[[str], str], None] = None,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """A run request per delivered partition, or a skip when there are none.

    The run key is the partition, not the file's mtime, which changes while
    a 3PL is still writing and would launch duplicate runs. A family whose
    partition can change after it loads passes `run_key_suffix`, e.g. a
    digest of the partition's files, so the change gets a run of its own.
    """
    context.log.info(f"{identifier} has deliveries for {partition_keys}")
    if not partition_keys:
        return dagster.SkipReason(skip_message=_constants.NO_FILE_FOUND)
    return dagster.SensorResult(
        run_requests=[
            dagster.RunRequest(
                run_key=(
                    f"loading_{identifier}__{partition_key}"
                    if run_key_suffix is None
                    else f"loading_{identifier}__{partition_key}__"
                    f"{run_key_suffix(partition_key)}"
                ),
                partition_key=partition_key,
            )
            for partition_key in partition_keys
        ]
    )


def oldest_unrequested(
    context: dagster.SensorEvaluationContext,
    identifier: str,
    result: Union[dagster.SensorResult, dagster.SkipReason],
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Only the oldest request whose key no run has taken yet, throttling a
    tick to one load of a table; only a deployment concurrency limit makes
    an overlap impossible."""
    if isinstance(result, dagster.SkipReason):
        return result
    unrequested = [
        request
        for request in result.run_requests or []
        if not was_requested(context, str(request.run_key))
    ]
    if not unrequested:
        return dagster.SkipReason(
            skip_message=f"Every {identifier} delivery is requested"
        )
    return dagster.SensorResult(run_requests=unrequested[:1])


def was_requested(
    context: dagster.SensorEvaluationContext, run_key: str
) -> bool:
    """Whether a run with this key exists, which Dagster would skip."""
    return bool(
        context.instance.get_runs(
            filters=dagster.RunsFilter(tags={RUN_KEY_TAG: run_key}),
            limit=1,
        )
    )


def register_account_jobs(account: str, identifiers: Iterable[str]) -> None:
    """Records reports' jobs as readers of one SFTP account.

    Each family registers its own jobs when its module loads, so no family
    imports another's; the code location loads every family before any
    sensor or schedule is evaluated.
    """
    registered = _ACCOUNT_JOBS.setdefault(account, [])
    registered.extend(
        identifier
        for identifier in identifiers
        if identifier not in registered
    )


def skip_reason_if_account_busy(
    context: Union[
        dagster.ScheduleEvaluationContext, dagster.SensorEvaluationContext
    ],
    account: str,
) -> Union[dagster.SkipReason, None]:
    """A skip while any job registered on an SFTP account has a run in
    flight, whichever 3PL it is for."""
    return skip_reason_if_any_job_runs(context, account_jobs(account))


def account_jobs(account: str) -> list[str]:
    """The jobs registered on an SFTP account, in registration order."""
    return list(_ACCOUNT_JOBS.get(account, []))


def skip_reason_if_any_job_runs(
    context: Union[
        dagster.ScheduleEvaluationContext, dagster.SensorEvaluationContext
    ],
    identifiers: Iterable[str],
) -> Union[dagster.SkipReason, None]:
    """A skip while any of these reports' jobs has a run in flight.

    Reports on one SFTP account must not read it at the same time.
    """
    for identifier in identifiers:
        skip_reason = utils.skip_reason_if_job_running(
            context, f"{_constants.THIRD_PARTY_LOGISTICS}_{identifier}"
        )
        if skip_reason:
            return skip_reason
    return None


def unloaded_partition_keys(
    context: dagster.ScheduleEvaluationContext,
    identifier: str,
    candidates: Iterable[str],
) -> list[str]:
    """The candidate partitions whose Snowflake table has not materialized.

    A sensor's run key is spent on request, so a failed run is never
    re-requested by the sensor; the backstop uses this to find it.
    """
    materialized = context.instance.get_materialized_partitions(
        dagster.AssetKey(f"{identifier}_snowflake_table")
    )
    return sorted(key for key in candidates if key not in materialized)
