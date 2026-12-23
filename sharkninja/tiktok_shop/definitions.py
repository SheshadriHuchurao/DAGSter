"""Dagster definitions for the TikTok Shop project.

Every storefront's assets, jobs, schedules, and sensors derive from its entry
in ``constants.SHOPS`` (see ``main.build_shop``); this module registers the
builds explicitly, so the shop registry is the single source of truth.
"""

from dagster_aws import s3

import dagster
from dagster import Definitions, EnvVar, ScheduleDefinition
from sharkninja.common import env_id
from sharkninja.common import utils as common_utils

from . import constants
from .assets import main

all_assets = [
    asset
    for build in main.SHOP_BUILDS.values()
    for asset in build.all_assets()
]

tiktok_s3_resource = s3.S3Resource(
    region_name="us-east-1",
    aws_access_key_id=EnvVar("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=EnvVar("AWS_SECRET_ACCESS_KEY"),
)


EXECUTION_TIMEZONE = "America/New_York"

# One standardized job per dataset per shop, keyed by shop label. Each shop's
# footprint (``Constants.datasets``) determines which jobs exist.
SHOP_JOBS: dict = {
    shop_label: build.jobs for shop_label, build in main.SHOP_BUILDS.items()
}

jobs = [
    _job for _shop_jobs in SHOP_JOBS.values() for _job in _shop_jobs.values()
]


# One schedule per clock-driven job. A shop's light datasets fire together at
# its region's morning slot; the heavy 202509 analytics LIST datasets fire at
# its overnight slot; the customer-service conversation list fires at its own
# slot, every few hours on the storefronts whose list cap covers less than a
# day. The DETAIL datasets are deliberately absent: they are load-driven
# and appear in ``detail_sensors`` below instead.
#
# Every job carries the ``tiktok_shop/shop`` run tag so a tag-concurrency
# limit of 1 per unique value could serialize runs sharing a shop's API
# credentials. That limit is not configured on the production deployment, so
# nothing here depends on it for ordering.
schedules = [
    ScheduleDefinition(
        name=f"{_job.name.removesuffix('_job')}_schedule",
        job=_job,
        cron_schedule=constants.schedule_cron(_shop_label, _dataset),
        execution_timezone=constants.schedule_timezone(
            _shop_label, _dataset, EXECUTION_TIMEZONE
        ),
        default_status=env_id.default_schedule_status,
    )
    for _shop_label, _shop_jobs in SHOP_JOBS.items()
    for _dataset, _job in _shop_jobs.items()
    if _dataset not in constants.ANALYTICS_DETAIL_DATASETS
]


def detail_run_request(
    shop_label: str,
    detail_dataset: str,
    load_run_id: str,
    materialised_at_epoch: float,
) -> dagster.RunRequest:
    """The RunRequest one shop's list load fires for one detail dataset.

    Keyed on the load's run id -- one detail run per list LOAD, not per clock
    period, so a retry or manual re-run is not collapsed into the day's first
    key and deferred to tomorrow. A RUNLESS materialisation (reported by hand
    from the UI) carries the empty run id
    ``dagster._core.storage.tags.RUNLESS_RUN_ID``, so fall back to the event
    timestamp; otherwise all of them key to the same string.
    """

    stamp = load_run_id or f"manual-{materialised_at_epoch:.3f}"
    return dagster.RunRequest(run_key=f"{shop_label}:{detail_dataset}:{stamp}")


def _build_detail_sensor(
    shop_label: str,
    detail_dataset: str,
    detail_job: (
        dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
    ),
) -> dagster.AssetSensorDefinition:
    """The sensor that runs one shop's ``detail_dataset`` after its list load.

    Keyed on the list pipeline's Snowflake load ASSET rather than the success
    of the list JOB, because that asset is what the detail run reads. A
    job-status trigger would also fire for a list run that succeeded without
    writing the table -- a narrowed selection, a re-run of one upstream step.
    """

    list_dataset = constants.ANALYTICS_LIST_FOR_DETAIL[detail_dataset]
    list_load_asset = dagster.AssetKey(
        f"{shop_label}_load_{list_dataset}_to_snowflake"
    )

    def _evaluation_fn(
        context: dagster.SensorEvaluationContext,
        asset_event: dagster.EventLogEntry,
    ) -> "dagster.RunRequest | dagster.SkipReason":
        # Dagster binds these two parameters BY POSITION, not by name or
        # annotation (get_asset_sensor_param_names), so reordering them still
        # type-checks and still lints while breaking every tick at runtime.
        # test_definitions_invariants evaluates a sensor for real to pin it.
        if detail_dataset == "messages":
            # The conversation list loads as often as hourly, so a
            # messages run still going when the next load lands would put a
            # second run on the same shop's credentials and quota, and
            # nothing else serialises them: the tiktok_shop/shop limit is not
            # configured and the rate limiters are per process. Skipping
            # costs one trigger and no data -- the cursor still advances, and
            # the gate re-reads everything outstanding on the next run.
            #
            # Messages only, and named rather than derived: whether a
            # dataset skips is a scheduling decision, not something its app
            # or its pairing implies. The video and SKU lists load once a
            # night, so their detail runs can only overlap after a list
            # retry; their sensors fire on every load.
            running = common_utils.skip_reason_if_job_running(
                context, detail_job.name
            )
            if running is not None:
                return running
        if not context.cursor:
            # First tick after this sensor appears in a deployment. An empty
            # cursor means no ``after_storage_id``, so Dagster hands back the
            # newest materialisation EVER recorded -- at rollout, last night's
            # stale list load. Firing on that would launch every shop's detail
            # job within one tick, the simultaneous hit on the shared quota
            # the regional stagger exists to prevent. Adopting the position
            # costs one list load's trigger -- a night for video, SKU and most
            # messages sensors, one repeat period for a busy shop's messages
            # -- and loses nothing: per-item staleness picks up whatever a
            # video or SKU tick skipped, and the message gate re-reads every
            # conversation still owed a walk.
            return dagster.SkipReason(
                f"Adopting the current {list_load_asset.to_user_string()} "
                f"position without running {detail_job.name}; the next list "
                "load fires a run."
            )
        return detail_run_request(
            shop_label,
            detail_dataset,
            asset_event.run_id,
            asset_event.timestamp,
        )

    return dagster.asset_sensor(
        name=f"{detail_job.name.removesuffix('_job')}_sensor",
        asset_key=list_load_asset,
        job=detail_job,
        minimum_interval_seconds=(constants.LIST_LOAD_SENSOR_INTERVAL_SECONDS),
        default_status=env_id.default_sensor_status,
    )(_evaluation_fn)


# One load sensor per shop per detail dataset. These are the sole trigger for
# the detail jobs, which hold no schedule at all. Built from the same
# ``SHOP_JOBS`` registry as the jobs and schedules, so a new storefront gets
# its sensors for free.
#
# A FAILED list run produces no materialisation event, so the detail job does
# not run. There is no fallback cron, so no path exists on which a detail run
# reads a list that was never refreshed; the next successful list load, retry
# or scheduled, fires it.
#
# Each shop's overnight slot (00:00-03:20) has to clear its own morning one
# (03:00-08:30) for the two-slot layout to hold, and it does once the list runs
# incremental: the largest list load is ~1,600 calls, about five minutes, and
# the largest gated detail run is ~3,700 items at 2.2222s, about two and a
# quarter hours. uk_ninja_kitchen, the worst case, starts at 01:40 and finishes
# around 04:00 against a 06:00 morning slot. The two ranges overlap across
# regions -- nl opens its lists at 03:20, after de's 03:00 morning -- so the
# clearance is per shop, and the shared quota absorbs the overlap.
#
# That margin is what a regression would eat. A list load that reverts to a
# full sweep, or a detail run that escapes the tier gate, pushes its detail
# run into the morning slot, where it shares the window with that shop's other
# jobs against the same credentials and quota -- and nothing serialises that:
# the ``tiktok_shop/shop`` tag-concurrency limit is not configured, and the
# rate limiters are per-process. The same gap means a list load retried twice
# fires three video or SKU detail runs on distinct run keys, concurrently.
# The messages sensor alone skips a tick while its job is still running; see
# the guard in ``_build_detail_sensor``.
detail_sensors = [
    _build_detail_sensor(_shop_label, _dataset, _job)
    for _shop_label, _shop_jobs in SHOP_JOBS.items()
    for _dataset, _job in _shop_jobs.items()
    if _dataset in constants.ANALYTICS_DETAIL_DATASETS
]

defs = Definitions(
    assets=[*all_assets],
    jobs=jobs,
    schedules=schedules,
    sensors=detail_sensors,
    resources={"tiktok_s3_resource": tiktok_s3_resource},
)
