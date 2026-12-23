"""The vendor_email domain's definitions: the mailbox sensor, one job per
feed, the quarantine job, the freshness sensor and the cleanup."""

from typing import Final

import dagster
from sharkninja.common import env_id, utils
from sharkninja.vendor_email import (
    _constants,
    _graph,
    catalog,
    cleanup,
    sensors,
)
from sharkninja.vendor_email.assets import (
    _checks,
    _factory,
    feeds,
    quarantine,
)

_LOADER: Final = utils.AssetLoader(_constants.DOMAIN)
_FEED_ASSETS: Final = _LOADER.load(feeds)
_QUARANTINE_ASSETS: Final = _LOADER.load(quarantine)


# In-process: a run has two short steps, so a process per step costs more
# than it isolates. FROM_FAILURE retries still resume per step.
_QUARANTINE_JOB: Final = utils.define_asset_job(
    _constants.DOMAIN,
    "quarantine",
    _QUARANTINE_ASSETS,
    executor_def=dagster.in_process_executor,
)
_FEED_JOBS: Final = {
    feed.feed_id: utils.define_asset_job(
        _constants.DOMAIN,
        feed.feed_id,
        dagster.AssetSelection.assets(*_factory.asset_names(feed)),
        executor_def=dagster.in_process_executor,
    )
    for feed in catalog.FEEDS
}
_TARGETS: Final = sensors.Targets(
    {feed_id: job.name for feed_id, job in _FEED_JOBS.items()},
    _QUARANTINE_JOB.name,
)
_FRESHNESS_CHECKS: Final = [
    check
    for feed in catalog.FEEDS
    for check in _checks.build_freshness_checks(feed)
]
_CHECKS: Final = [*_FRESHNESS_CHECKS, _checks.nothing_quarantined]
# Reads only Dagster's records. PROD-only, like the mailbox sensor: no
# mail loads elsewhere, so every check would fail there.
_FRESHNESS_SENSOR: Final = dagster.build_sensor_for_freshness_checks(
    freshness_checks=_FRESHNESS_CHECKS,
    name=_constants.FRESHNESS_SENSOR_NAME,
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=sensors.default_status(env_id.environment),
)
_CLEANUP_SCHEDULE: Final = dagster.ScheduleDefinition(
    name=_constants.CLEANUP_SCHEDULE_NAME,
    cron_schedule=_constants.CLEANUP_CRON,
    job=cleanup.vendor_email_mailbox_cleanup,
    execution_timezone="UTC",
    # PROD-only, like the sensors. The op refuses outside PROD. This status
    # stops a daily run that does nothing in each branch deployment.
    default_status=dagster.DefaultScheduleStatus(
        sensors.default_status(env_id.environment).value
    ),
)


@dagster.sensor(
    name=_constants.SENSOR_NAME,
    jobs=[*_FEED_JOBS.values(), _QUARANTINE_JOB],
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=sensors.default_status(env_id.environment),
    description=(
        "Requests a feed or quarantine run per mailbox delivery, and the "
        "feed run of each file that the content check resolved. Read-only."
    ),
)
def vendor_email_sensor(
    context: dagster.SensorEvaluationContext,
    vendor_email_reader: _graph.MailReader,
) -> dagster.SensorResult:
    """Requests a run for every delivery not already run."""
    return sensors.evaluate_tick(
        context,
        vendor_email_reader,
        catalog.FEEDS,
        _TARGETS,
        context.instance,
    )


def _graph_resource(kind: type[_graph.MailReader]) -> _graph.MailReader:
    """A Graph client for the vendor mailbox, of the given kind."""
    return kind(
        mailbox=_constants.MAILBOX_UPN,
        tenant_id=dagster.EnvVar(_constants.GRAPH_TENANT_ID_VAR),
        client_id=dagster.EnvVar(_constants.GRAPH_CLIENT_ID_VAR),
        client_secret=dagster.EnvVar(_constants.GRAPH_CLIENT_SECRET_VAR),
    )


defs = dagster.Definitions(
    assets=[*_FEED_ASSETS, *_QUARANTINE_ASSETS],
    jobs=[
        _QUARANTINE_JOB,
        *_FEED_JOBS.values(),
        cleanup.vendor_email_mailbox_cleanup,
    ],
    asset_checks=_CHECKS,
    sensors=[vendor_email_sensor, _FRESHNESS_SENSOR],
    schedules=[_CLEANUP_SCHEDULE],
    resources={
        "vendor_email_reader": _graph_resource(_graph.MailReader),
        "vendor_email_mover": _graph_resource(_graph.MailMover),
    },
)
