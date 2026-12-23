"""In this module is an object containing 3PL Dagster definitions."""

# pylint: disable=R0801
# isort: skip_file

import datetime
import logging
import pathlib
from collections.abc import Iterator
from typing import Final, Union

from paramiko import sftp_attr

import dagster
from sharkninja.common import asset_config, constants, env_id, sftp, utils
from sharkninja.common.constants import FIVE_MINUTES
from sharkninja.third_party_logistics import (
    _common,
    _constants,
    _sftp_automation,
    _unis_migrated_automation,
    families,
)
from sharkninja.third_party_logistics.assets import (
    barrett_cyclecount as barrett_cyclecount_assets,
)
from sharkninja.third_party_logistics.assets import (
    barrett_cyclecount_checks,
)
from sharkninja.third_party_logistics.assets import (
    barrett_inventory as barrett_inventory_assets,
)
from sharkninja.third_party_logistics.assets import (
    _gxo_family,
)
from sharkninja.third_party_logistics.assets import (
    gxo_assets,
)
from sharkninja.third_party_logistics.assets import (
    memgxo_assets,
)
from sharkninja.third_party_logistics.assets import (
    motivational_inventory as motivational_inventory_assets,
)
from sharkninja.third_party_logistics.assets import (
    unis_assets as unis_cyclecount_assets,
)
from sharkninja.third_party_logistics.assets import (
    unis_assets_migrated,
)
from sharkninja.third_party_logistics.assets import (
    unis_inventory as unis_inventory_assets,
)
from sharkninja.third_party_logistics.assets import (
    universal_assets,
)


_SENSOR_CURSOR_ADVANCES_BEFORE_RUN_EXPLANATION: Final = """
This is NOT just a workaround for flaky sensor-triggered runs - it is
load-bearing for correctness and must not be deleted as redundant. The
paired sensor commits its cursor in the `SensorResult` at REQUEST time,
before the requested run has actually executed. If that run then fails
(e.g. a Snowflake outage), the cursor has already advanced past the
file's mtime, so every later sensor tick evaluates `not max_mtime >
cursor`, returns a skip, and the file is never loaded again. This daily
schedule is the only thing that recovers from that permanent data gap.
"""


_asset_loader = utils.AssetLoader(_constants.THIRD_PARTY_LOGISTICS)
_barrett_cyclecount_assets = _asset_loader.load(barrett_cyclecount_assets)
# Checks live alongside the assets they check, but are collected here:
# `AssetLoader` gathers assets only.
_barrett_cyclecount_asset_checks = [
    barrett_cyclecount_checks.barrett_cyclecount_columns_are_declared,
]
_barrett_inventory_assets = _asset_loader.load(barrett_inventory_assets)
_gxo_assets = _asset_loader.load(gxo_assets)
_memgxo_assets = _asset_loader.load(memgxo_assets)
_motivational_inventory_assets = _asset_loader.load(
    motivational_inventory_assets
)
_unis_inventory_assets = _asset_loader.load(unis_inventory_assets)
_unis_cyclecount_assets = _asset_loader.load(unis_cyclecount_assets)
_unis_migrated_assets = _asset_loader.load(unis_assets_migrated)
_universal_inventory_assets = _asset_loader.load(universal_assets)
# pylint: disable=assignment-from-no-return
# `utils.define_asset_job`, not `dagster.define_asset_job`: the factory is
# the standard for new jobs in this repo (20 use sites) and is what attaches
# the `domain` run tag. The five older jobs below predate it and are left
# alone; consistency with them is not a reason to add a sixth job without
# the tag.
_barrett_cyclecount_job = utils.define_asset_job(
    _constants.THIRD_PARTY_LOGISTICS,
    "barrett_cyclecount",
    _barrett_cyclecount_assets,
)
# One job a site, not one a report: the four reports arrive in one batch
# and share an SFTP account, so loading them together is what keeps four
# concurrent sessions off that account. A malformed file still costs only
# its own report's partition - each report's chain is independent within the
# run - while the other site's job is untouched either way.
# In process, so the four reports load one after another. Their four asset
# chains are independent roots, so a parallel executor starts all four
# downloads at once against the one SFTP account both sites share. That was
# observed to work on 2026-09-03 - four concurrent sessions, no refusals -
# so this is not guarding a proven limit; it guards an undocumented one, on
# an account where a sibling 3PL's account refused a second session during
# the 2026-08-27 incident. Serializing costs about twenty seconds a run:
# one delivery a report a day, all small.
#
# Set on each job rather than on `Definitions`, because the root
# `Definitions.merge` forbids more than one `Definitions`-level executor -
# the same reason `pii_redaction` does it this way.
#
# Two paths this does NOT cover, which is why the `_local` assets also take
# a pool: the GXO job overlapping the MEMGXO one, and an ad-hoc
# materialization from the Assets UI, which runs under Dagster's implicit
# `__ASSET_JOB` and so does not inherit this executor at all.
_gxo_job = utils.define_asset_job(
    _constants.THIRD_PARTY_LOGISTICS,
    "gxo",
    _gxo_assets,
    executor_def=dagster.in_process_executor,
)
_memgxo_job = utils.define_asset_job(
    _constants.THIRD_PARTY_LOGISTICS,
    "memgxo",
    _memgxo_assets,
    executor_def=dagster.in_process_executor,
)
_barrett_inventory_job = dagster.define_asset_job(
    name=str(barrett_inventory_assets.DATA_SET_DEF.data_set_name),
    selection=_barrett_inventory_assets,
)
_motivational_inventory_job = dagster.define_asset_job(
    name=str(motivational_inventory_assets.DATA_SET_DEF.data_set_name),
    selection=_motivational_inventory_assets,
)
_unis_inventory_job = dagster.define_asset_job(
    name=str(unis_inventory_assets.DATA_SET_DEF.data_set_name),
    selection=_unis_inventory_assets,
)
_unis_cyclecount_job = dagster.define_asset_job(
    name="unis_cyclecount", selection=_unis_cyclecount_assets
)
_universal_inventory_job = dagster.define_asset_job(
    name="universal_inventory", selection=_universal_inventory_assets
)
# pylint: enable=assignment-from-no-return


@dagster.sensor(
    job=_barrett_inventory_job,
    minimum_interval_seconds=FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def barrett_inventory(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> dagster.SensorResult:
    """Checks the SFTP site for Barrett inventory files."""
    file_names = _list_dir(
        context.log,
        multiple_sftp_resource,
        barrett_inventory_assets.INITIAL_SFTP_DIRECTORY,
    )
    inventory_file_names = [
        name for name in file_names if name.startswith("2350_InventorySync_")
    ]
    context.log.info(f"Found {len(inventory_file_names)} inventory files")
    if not inventory_file_names:
        return dagster.SensorResult(
            skip_reason=dagster.SkipReason(
                skip_message=_constants.NO_FILE_FOUND
            )
        )
    timestamps = [_extract_timestamp(name) for name in inventory_file_names]
    last_timestamp = timestamps[-1]
    context.log.info(f"Most recent timestamp: {last_timestamp}")
    return dagster.SensorResult(
        run_requests=[
            dagster.RunRequest(
                run_key=last_timestamp, partition_key=last_timestamp
            )
        ],
        dynamic_partitions_requests=[
            _common.barrett_partitions_def.build_add_request(timestamps)
        ],
    )


@dagster.sensor(
    job=_motivational_inventory_job,
    minimum_interval_seconds=FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def motivational_inventory(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest | dagster.SkipReason]:
    """Checks the SFTP site for Motivational inventory files."""
    file_names = _list_dir(
        context.log,
        multiple_sftp_resource,
        motivational_inventory_assets.INITIAL_SFTP_DIRECTORY,
    )
    no_file_found = True
    for merchant_id in motivational_inventory_assets.MERCHANT_IDS:
        merchant_file_names = [
            name
            for name in file_names
            if name.startswith(merchant_id) and name.endswith(".txt")
        ]
        if merchant_file_names:
            no_file_found = False
            last_file_name = merchant_file_names[-1]
            context.log.info(
                f"Last file for merchant {merchant_id}"
                f' in directory: "{last_file_name}"'
            )
            path = pathlib.Path(last_file_name)
            raw_date = path.stem.split("-")[-1]
            date = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:]}"
            yield dagster.RunRequest(
                run_key=last_file_name,
                partition_key=dagster.MultiPartitionKey(
                    {
                        motivational_inventory_assets.DATE: date,
                        motivational_inventory_assets.MERCHANT_ID: merchant_id,
                    }
                ),
            )
    if no_file_found:
        yield dagster.SkipReason(skip_message=_constants.NO_FILE_FOUND)


@dagster.sensor(
    job=_unis_inventory_job,
    minimum_interval_seconds=constants.FIFTEEN_MINUTES,
    default_status=env_id.default_sensor_status,
)
def unis_inventory(
    context: dagster.SensorEvaluationContext, unis_sftp_resource: sftp.Resource
) -> Iterator[dagster.RunRequest | dagster.SkipReason]:
    """Checks the SFTP site for UNIS inventory files."""
    file_names = _list_dir(
        context.log,
        unis_sftp_resource,
        unis_inventory_assets.INITIAL_SFTP_DIRECTORY,
    )
    if file_names:
        last_file_name = file_names[-1]
        context.log.info(f'Last file in directory: "{last_file_name}"')
        date = last_file_name.split("_")[-2]
        yield dagster.RunRequest(run_key=date, partition_key=date)
    else:
        yield dagster.SkipReason(skip_message=_constants.NO_FILE_FOUND)


@dagster.sensor(
    job=_unis_cyclecount_job,
    minimum_interval_seconds=FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def unis_cyclecount(
    context: dagster.SensorEvaluationContext, unis_sftp_resource: sftp.Resource
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for UNIS CycleCount files.

    Iterates `_constants.UNIS_CONFIGS` rather than watching only its first
    entry, for the reason spelled out in `universal_inventory_sensor`: the
    job loads every directory in the list, so watching fewer of them lets a
    delivery into an unwatched one wait for the daily schedule. There is one
    entry today, so this is not a behaviour change - it is what stops adding
    a second one from silently re-creating that bug.
    """
    file_attributes: list[sftp_attr.SFTPAttributes] = []
    for config in _constants.UNIS_CONFIGS:
        file_attributes.extend(
            sftp.list_attr_tolerating_missing_directory(
                context.log,
                unis_sftp_resource,
                pathlib.Path("/") / config.remote_directory,
                # Matches this config's own loader glob so a stray
                # non-`.xlsx` file (or an Excel lock file like
                # `~$Book.xlsx`) cannot fire an empty run that still
                # advances the cursor, permanently masking a genuinely new
                # delivery with an older mtime.
                name_pattern=config.pattern,
            )
        )
    updated_timestamp = _get_updated_timestamp(
        context=context, file_attributes=file_attributes
    )
    if not updated_timestamp:
        return dagster.SkipReason(skip_message="No new files detected")

    return dagster.SensorResult(
        run_requests=[
            dagster.RunRequest(
                run_key=f"loading_unis_cyclecount__{updated_timestamp}"
            ),
        ],
        cursor=str(updated_timestamp),
    )


@dagster.schedule(
    cron_schedule="0 13 * * *",
    job=_unis_cyclecount_job,
    default_status=env_id.default_schedule_status,
)
def unis_cyclecount_additional_schedule() -> dagster.RunRequest:
    """Daily schedule for the UNIS Cycle Count job.

    See `_SENSOR_CURSOR_ADVANCES_BEFORE_RUN_EXPLANATION` for why this exists:
    it recovers a permanent data gap the `unis_cyclecount` sensor can
    silently create. 1pm UTC == 8am EST / 9am EDT.
    """
    current_runtime = datetime.datetime.now(tz=datetime.timezone.utc).strftime(
        "%Y-%m-%d"
    )
    return dagster.RunRequest(
        run_key=f"loading_unis_cyclecount__manual__{current_runtime}"
    )


@dagster.sensor(
    job=_barrett_cyclecount_job,
    minimum_interval_seconds=FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def barrett_cyclecount(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for Barrett CycleCount files.

    Skips a tick while a run of the job is still in flight, and so does
    `barrett_cyclecount_additional_schedule`, because a second concurrent
    run of an unpartitioned full reload can only repeat the first one's
    work. Skipping costs nothing: a skipped tick leaves the cursor where it
    is, so the next tick sees the same new file.

    The check is an optimisation, not the thing that makes overlap safe.
    Two independent triggers cannot be excluded by a check-then-request -
    both can observe an idle job before either run exists - so correctness
    is in the load itself: each run downloads into its own directory (see
    `_download_dir`) and publishes with one atomic statement (see
    `overwrite_barrett_cyclecount.sql`). An overlap therefore wastes a run
    rather than corrupting the table.
    """
    skip_reason = utils.skip_reason_if_job_running(
        context, _barrett_cyclecount_job.name
    )
    if skip_reason:
        return skip_reason
    file_attributes = sftp.list_attr_tolerating_missing_directory(
        context.log,
        multiple_sftp_resource,
        barrett_cyclecount_assets.INITIAL_SFTP_DIRECTORY,
        # The watched folder also holds a non-`.xlsx` file; without this,
        # touching it would fire an empty run yet still advance the
        # cursor, permanently masking a genuinely new `.xlsx` with an
        # older mtime. Matches the loader's own glob so the two never
        # disagree on what counts as "a file".
        name_pattern=_constants.BARRETT_CYCLECOUNT_FILE_PATTERN,
        # Excludes a file still being uploaded, so this sensor never fires
        # a run - or advances the cursor - against a truncated workbook.
        # The loader applies the same gate, so a file that settles between
        # the two is simply loaded by the following run.
        minimum_age_seconds=_constants.BARRETT_CYCLECOUNT_MINIMUM_AGE,
    )
    # This count is taken AFTER the `.xlsx` glob above, so neither a sheet
    # rename nor a new file-name scheme (still `.xlsx`) will move it - only
    # a change of extension would. Logged as a liveness signal for the
    # watched directory; `barrett_cyclecount_csv` is what actually fails a
    # run when the sheet itself disappears.
    context.log.info(f"Found {len(file_attributes)} files in the directory")
    updated_timestamp = _get_updated_timestamp(
        context=context, file_attributes=file_attributes
    )
    if not updated_timestamp:
        return dagster.SkipReason(skip_message="No new files detected")

    return dagster.SensorResult(
        run_requests=[
            dagster.RunRequest(
                run_key=f"loading_barrett_cyclecount__{updated_timestamp}"
            ),
        ],
        cursor=str(updated_timestamp),
    )


@dagster.schedule(
    # Deliberately offset from the shared "0 13 * * *" slot the UNIS and
    # Universal schedules share: those two fire together at 13:00, and all
    # three jobs write into the same `third_party_logistics` Snowflake
    # schema over the same warehouse. This offset keeps Barrett's full
    # reload out of that concurrent write rather than joining it.
    cron_schedule=_constants.BARRETT_CYCLECOUNT_SCHEDULE_CRON,
    job=_barrett_cyclecount_job,
    default_status=env_id.default_schedule_status,
)
def barrett_cyclecount_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest | dagster.SkipReason:
    """Daily schedule for the Barrett Cycle Count job.

    See `_SENSOR_CURSOR_ADVANCES_BEFORE_RUN_EXPLANATION` for why this exists:
    it recovers a permanent data gap the `barrett_cyclecount` sensor can
    silently create. 1:30pm UTC == 8:30am EST / 9:30am EDT, close to but
    offset from the sibling jobs' slot (see the cron comment above).

    Skips while a run is already in flight, for the reason described on
    `barrett_cyclecount` - this schedule and that sensor are the two
    triggers that can overlap, and that docstring also records why the skip
    is an optimisation rather than the safeguard.
    """
    skip_reason = utils.skip_reason_if_job_running(
        context, _barrett_cyclecount_job.name
    )
    if skip_reason:
        return skip_reason
    current_runtime = datetime.datetime.now(tz=datetime.timezone.utc).strftime(
        "%Y-%m-%d"
    )
    return dagster.RunRequest(
        run_key=f"loading_barrett_cyclecount__manual__{current_runtime}"
    )


@dagster.sensor(
    job=_universal_inventory_job,
    minimum_interval_seconds=FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def universal_inventory_sensor(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for Universal files.

    `_universal_inventory_job` loads both directories in
    `_constants.UNIVERSAL_CONFIGS` (`Universal` and `Universal/CycleCount`),
    so both must be watched here too: a delivery landing only in the
    `CycleCount` subdirectory must still move the cursor, or it silently
    waits for the daily recovery schedule instead of firing this sensor.
    """
    file_attributes: list[sftp_attr.SFTPAttributes] = []
    for config in _constants.UNIVERSAL_CONFIGS:
        directory = pathlib.Path("/") / config.remote_directory
        file_attributes.extend(
            sftp.list_attr_tolerating_missing_directory(
                context.log,
                multiple_sftp_resource,
                directory,
                # Matches this config's own loader glob so a stray file
                # unrelated to that loader (e.g. a leftover file in
                # `Universal` or `Universal/CycleCount`) cannot fire an
                # empty run that still advances the cursor, permanently
                # masking a genuinely new delivery with an older mtime.
                name_pattern=config.pattern,
            )
        )
    updated_timestamp = _get_updated_timestamp(
        context=context, file_attributes=file_attributes
    )
    if not updated_timestamp:
        return dagster.SkipReason(skip_message="No new files detected")

    return dagster.SensorResult(
        run_requests=[
            dagster.RunRequest(
                run_key=f"loading_universal__{updated_timestamp}"
            ),
        ],
        cursor=str(updated_timestamp),
    )


@dagster.schedule(
    cron_schedule="0 13 * * *",
    job=_universal_inventory_job,
    default_status=env_id.default_schedule_status,
)
def universal_inventory_additional_schedule() -> dagster.RunRequest:
    """Daily schedule for the Universal inventory job.

    See `_SENSOR_CURSOR_ADVANCES_BEFORE_RUN_EXPLANATION` for why this exists:
    it recovers a permanent data gap the `universal_inventory_sensor` can
    silently create. 1pm UTC == 8am EST / 9am EDT.
    """
    current_runtime = datetime.datetime.now(tz=datetime.timezone.utc).strftime(
        "%Y-%m-%d"
    )
    return dagster.RunRequest(
        run_key=f"loading_universal__manual__{current_runtime}"
    )


def _skip_reason_if_either_site_runs(
    context: Union[
        dagster.ScheduleEvaluationContext, dagster.SensorEvaluationContext
    ],
) -> Union[dagster.SkipReason, None]:
    """A skip while *either* GXO-family job has a non-terminal run.

    Both sites' jobs read the one SFTP account, and concurrent reads on it
    contend - the account that refused a second session during the
    2026-08-27 incident was UNIS's, and nothing documents what this one
    allows. Each site's own overlap guard is not enough for that, because
    the two jobs are separate: GXO's sensor would happily launch while
    MEMGXO's job held the account.

    The `gxo_sftp` pool is the only other control, and a pool caps nothing
    until a limit is configured on the deployment - so this is what makes
    the serialization hold on a deployment where that has not been done.
    It covers every automated launch, both sensors and both schedules. It
    cannot cover an ad-hoc materialization from the Assets UI or a
    backfill, which is why the pool limit is still worth configuring.

    Args:
        context: The evaluating sensor's or schedule's context.

    Returns:
        The first site's skip reason, or `None` when neither is running.
    """
    for site in _constants.GXO_FAMILY_SITES:
        skip_reason = utils.skip_reason_if_job_running(
            context, f"{_constants.THIRD_PARTY_LOGISTICS}_{site}"
        )
        if skip_reason:
            return skip_reason
    return None


def _gxo_family_partition_keys(
    context: Union[
        dagster.SensorEvaluationContext, dagster.ScheduleEvaluationContext
    ],
    gxo_sftp_resource: sftp.Resource,
    configs: list[asset_config.SFTPConfig],
    site: str,
    today: datetime.date,
) -> list[str]:
    """The dates in the lookback for which one site has delivered all four
    of its reports.

    Takes either context because the backstop schedule asks exactly this
    question before requesting a partition - same globs, same completeness
    rule - and only `context.log` is used here.

    Each report's own glob is applied rather than listing the directory
    unfiltered, because both sites deliver into `/Received` and three of the
    four stems begin `Inventory`: an unfiltered listing would let one site's
    sensor request a partition for the other site's delivery, whose files
    this site's assets would then fail to find.

    A date is returned only once every report has a file for it. The whole
    batch is uploaded together - measured at 08:53 UTC on the live account -
    so a partial listing means an upload still in progress, and requesting
    it would spend the partition's one run key on a run whose missing
    reports must fail. Waiting costs a five-minute tick; not waiting costs
    the day, until the backstop schedule recovers it.

    Args:
        context: The evaluating sensor's context, for its logger.
        gxo_sftp_resource: The account both sites deliver to.
        configs: The site's report configs.
        site: The site's name, for its own first partition date.
        today: The evaluation's date, which the lookback ends on.

    Returns:
        The complete dates, oldest first, each a valid partition key.
    """
    earliest = max(
        _constants.GXO_FAMILY_PARTITION_START_DATES[site],
        (
            today
            - datetime.timedelta(days=_constants.GXO_SENSOR_LOOKBACK_DAYS)
        ).isoformat(),
    )
    site_partitions_def = _gxo_family.build_partitions_def(site)
    dates_by_report: dict[str, set[str]] = {}
    for config in configs:
        file_attributes = sftp.list_attr_tolerating_missing_directory(
            context.log,
            gxo_sftp_resource,
            _gxo_family.INITIAL_SFTP_DIRECTORY,
            # The same glob the report's assets download with, so the sensor
            # and the load can never disagree on what belongs to a report.
            name_pattern=config.pattern,
            # `/Received` only, deliberately. `find_delivered_file` also
            # searches the report's archive folder, but this must not: the
            # archive holds roughly 3.4 years of deliveries, so a sensor
            # reading it would request a partition for every historical date
            # on its first tick. The sensor's job is to notice a new
            # delivery; reaching into the archive is the asset's job, once a
            # partition has been asked for.
            # Excludes a file still being uploaded, so this sensor never
            # requests a partition against a truncated CSV. This is what
            # replaces the blind fifteen-minute sleep the dlt pipelines in
            # this module use; see `_gxo_family`'s module docstring.
            minimum_age_seconds=_constants.GXO_MINIMUM_AGE,
        )
        dates_by_report[config.identifier] = {
            date
            for attributes in file_attributes
            if (date := _gxo_family.delivery_date(attributes.filename))
            # A date before this site's first partition cannot be
            # requested, and `/Received` has held a 2023 reject before now.
            # Older history is a backfill's, so it stays out of every tick.
            and date >= earliest
            # A future or impossible date in a name has no partition, and
            # Dagster would reject the whole tick's result over it.
            and site_partitions_def.has_partition_key(date)
        }
    complete = set.intersection(*dates_by_report.values())
    for identifier, dates in dates_by_report.items():
        incomplete = sorted(dates - complete)
        if incomplete:
            context.log.info(
                f"`{identifier}` has files for {incomplete}, which other "
                "reports do not; waiting for the rest of the batch"
            )
    return sorted(complete)


def _gxo_family_sensor_result(
    context: dagster.SensorEvaluationContext,
    gxo_sftp_resource: sftp.Resource,
    configs: list[asset_config.SFTPConfig],
    site: str,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """One GXO-family site's sensor result.

    The run key is the delivery's date, which is what makes this sensor
    immune to the failure that cost the deprecated pipeline four red runs on
    2026-08-27. That sensor keyed on the file's mtime, and mtime advances
    while a 3PL is still writing the file, so successive ticks minted
    different keys for one delivery and launched duplicate concurrent runs
    for one partition. A date cannot move, so Dagster itself guarantees one
    run a day a site however many ticks see the batch - no mtime cursor is
    needed, and none is kept.

    Args:
        context: The evaluating sensor's context.
        gxo_sftp_resource: The account both sites deliver to.
        configs: The site's report configs.
        site: The site's name, for the run key and the logs.

    Returns:
        A run request for the oldest complete delivery not yet requested, or
        a skip.
    """
    skip_reason = _skip_reason_if_either_site_runs(context)
    if skip_reason:
        return skip_reason
    partition_keys = _gxo_family_partition_keys(
        context,
        gxo_sftp_resource,
        configs,
        site,
        datetime.datetime.now(tz=datetime.timezone.utc).date(),
    )
    context.log.info(
        f"{site.upper()} has complete deliveries for {partition_keys}"
    )
    if not partition_keys:
        return dagster.SkipReason(skip_message=_constants.NO_FILE_FOUND)
    return _sftp_automation.oldest_unrequested(
        context,
        site,
        dagster.SensorResult(
            run_requests=[
                dagster.RunRequest(
                    run_key=f"loading_{site}__{partition_key}",
                    partition_key=partition_key,
                )
                for partition_key in partition_keys
            ]
        ),
    )


def _gxo_family_schedule_request(
    context: dagster.ScheduleEvaluationContext,
    gxo_sftp_resource: sftp.Resource,
    configs: list[asset_config.SFTPConfig],
    site: str,
) -> dagster.RunRequest | dagster.SkipReason:
    """One GXO-family site's daily backstop run request.

    See `_SENSOR_CURSOR_ADVANCES_BEFORE_RUN_EXPLANATION`. These sensors keep
    no cursor, so the gap it describes cannot open here; what remains is
    that a run key is spent when the run is requested, so a requested run
    that fails is one the sensor will not request again. This schedule is
    what re-requests that partition, under a run key of its own.

    Re-running a partition the sensor already loaded is harmless rather than
    duplicating rows, because a load replaces its date's rows.

    By the time this fires the day's batch has usually left `/Received` -
    measured empty at 14:47 UTC on 2026-09-03 - so this slot depends on
    `_gxo_family.find_delivered_file` falling back to the report's archive
    folder. Without that fallback every one of these runs would fail, which
    is worse than having no backstop at all: a job that is red every day
    trains everyone to ignore it.

    That same reasoning is why this asks whether the batch exists before
    requesting it. Requesting unconditionally is harmless for a site that
    delivers daily and a red run every single day for one that has stopped -
    and MEMGXO is exactly that: its newest delivery is 2025-02-17, so an
    unconditional request would fail at `find_delivered_file` on every tick
    in STG and PROD, where schedules run. A skip with a reason says the same
    thing without a failed run.

    Args:
        context: The evaluating schedule's context.
        gxo_sftp_resource: The account both sites deliver to.
        configs: The site's report configs, for the completeness check.
        site: The site's name, for the run key.

    Returns:
        A run request for the tick's partition, or a skip.
    """
    skip_reason = _skip_reason_if_either_site_runs(context)
    if skip_reason:
        return skip_reason
    # The batch for a date is delivered on that date, so the partition this
    # slot exists to recover is the one for the tick's own date - taken from
    # the tick rather than the wall clock. A tick that Dagster evaluates
    # late, or replays, can run after the UTC date has rolled over, and
    # `now()` would then recover the wrong day and mint a run key for it.
    partition_key = context.scheduled_execution_time.strftime("%Y-%m-%d")
    if partition_key not in _gxo_family_partition_keys(
        context,
        gxo_sftp_resource,
        configs,
        site,
        context.scheduled_execution_time.date(),
    ):
        return dagster.SkipReason(
            f"`{site}` has no complete delivery for {partition_key}; "
            "nothing to recover"
        )
    return dagster.RunRequest(
        run_key=f"loading_{site}__manual__{partition_key}",
        partition_key=partition_key,
    )


@dagster.sensor(
    job=_gxo_job,
    minimum_interval_seconds=FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def gxo(
    context: dagster.SensorEvaluationContext,
    gxo_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for the GXO site's four reports.

    Five minutes, against a batch that lands at 08:53 UTC and settles for
    `_constants.GXO_MINIMUM_AGE`: the delivery is eligible at ~08:58:45 and
    caught by ~09:00, comfortably inside the 90 minutes the files are
    measured to persist.
    """
    return _gxo_family_sensor_result(
        context, gxo_sftp_resource, _constants.GXO_CONFIGS, "gxo"
    )


@dagster.schedule(
    cron_schedule=_constants.GXO_SCHEDULE_CRON,
    job=_gxo_job,
    default_status=env_id.default_schedule_status,
)
def gxo_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    gxo_sftp_resource: sftp.Resource,
) -> dagster.RunRequest | dagster.SkipReason:
    """Daily backstop for the GXO job, at 2pm UTC.

    Offset from the sibling jobs' slots for the reason on
    `_constants.GXO_SCHEDULE_CRON`. See `_gxo_family_schedule_request`.
    """
    return _gxo_family_schedule_request(
        context, gxo_sftp_resource, _constants.GXO_CONFIGS, "gxo"
    )


@dagster.sensor(
    job=_memgxo_job,
    minimum_interval_seconds=FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def memgxo(
    context: dagster.SensorEvaluationContext,
    gxo_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for the MEMGXO site's four reports.

    Watches the same directory and the same account as `gxo`, filtered to
    this site's own file-name prefix - see `_gxo_family_partition_keys` for
    why that filter is load bearing rather than tidiness.

    Expect this to skip indefinitely. The newest file in every
    `/Archive/MEMGXO/*` folder is dated 2025-02-17 and the four
    `MEMGXO_*` tables were last written the same day, so the site appears to
    have been decommissioned. It is built because GDPM-10665 asks for it,
    and a site that delivers nothing costs a listing every five minutes;
    confirm with the ticket owner before relying on these four tables.
    """
    return _gxo_family_sensor_result(
        context, gxo_sftp_resource, _constants.MEMGXO_CONFIGS, "memgxo"
    )


@dagster.schedule(
    cron_schedule=_constants.MEMGXO_SCHEDULE_CRON,
    job=_memgxo_job,
    default_status=env_id.default_schedule_status,
)
def memgxo_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    gxo_sftp_resource: sftp.Resource,
) -> dagster.RunRequest | dagster.SkipReason:
    """Daily backstop for the MEMGXO job, at 2:30pm UTC.

    Half an hour after `gxo_additional_schedule`, because both jobs read the
    same SFTP account and concurrent reads on it contend with each other.
    See `_gxo_family_schedule_request`.
    """
    return _gxo_family_schedule_request(
        context, gxo_sftp_resource, _constants.MEMGXO_CONFIGS, "memgxo"
    )


_defs = dagster.Definitions(
    assets=[
        *_barrett_cyclecount_assets,
        *_barrett_inventory_assets,
        *_gxo_assets,
        *_memgxo_assets,
        *_motivational_inventory_assets,
        *_unis_inventory_assets,
        *_unis_cyclecount_assets,
        *_unis_migrated_assets,
        *_universal_inventory_assets,
    ],
    asset_checks=_barrett_cyclecount_asset_checks,
    resources={
        "unis_sftp_resource": sftp.Resource(
            host="usftp.sharkninja.com",
            username=dagster.EnvVar("UNIS_SFTP_USER"),
            password=dagster.EnvVar("UNIS_SFTP_PASS"),
        ),
        # Serves both the GXO and MEMGXO sites: one warehouse operator
        # delivers both sites' reports to this one account, which is what
        # GDPM-10665 means by their sharing credentials and host. These two
        # variables already exist on `sharkninja.dagster.cloud`, set for the
        # deprecated pipeline's code location, and Dagster+ environment
        # variables are visible to every code location in the org.
        "gxo_sftp_resource": sftp.Resource(
            host="usftp.sharkninja.com",
            username=dagster.EnvVar("GXO_SFTP_USER"),
            password=dagster.EnvVar("GXO_SFTP_PASS"),
        ),
        "multiple_sftp_resource": sftp.Resource(
            host="caftp.sharkninja.com",
            username=dagster.EnvVar("MULTIPLE_SFTP_USER"),
            password=dagster.EnvVar("MULTIPLE_SFTP_PASS"),
        ),
    },
    jobs=[
        _barrett_cyclecount_job,
        _barrett_inventory_job,
        _gxo_job,
        _memgxo_job,
        _motivational_inventory_job,
        _unis_inventory_job,
        _unis_cyclecount_job,
        _unis_migrated_automation.unis_cyclecount_migrated_job,
        _unis_migrated_automation.unis_inventory_migrated_job,
        _universal_inventory_job,
    ],
    sensors=[
        barrett_cyclecount,
        barrett_inventory,
        gxo,
        memgxo,
        motivational_inventory,
        unis_inventory,
        unis_cyclecount,
        _unis_migrated_automation.unis_cyclecount_migrated,
        _unis_migrated_automation.unis_inventory_migrated,
        universal_inventory_sensor,
    ],
    schedules=[
        barrett_cyclecount_additional_schedule,
        gxo_additional_schedule,
        memgxo_additional_schedule,
        unis_cyclecount_additional_schedule,
        _unis_migrated_automation.unis_cyclecount_migrated_additional_schedule,
        _unis_migrated_automation.unis_inventory_migrated_additional_schedule,
        universal_inventory_additional_schedule,
    ],
)


# Partners under `families` own their definitions.
defs = dagster.Definitions.merge(_defs, *families.FAMILY_DEFINITIONS)


def _list_dir(
    logger: logging.Logger,
    sftp_resource: sftp.Resource,
    directory: pathlib.Path,
) -> list[str]:
    """Lists the files in a directory on an SFTP server."""
    logger.info(f'Checking directory "{directory}"')
    sftp_client = sftp_resource.get_client()
    try:
        sftp_client.chdir(str(directory))
        return sorted(sftp_client.listdir())
    finally:
        sftp.close_client(logger, sftp_client)


def _extract_timestamp(file_name: str) -> str:
    """Extracts the timestamp from a Barrett inventory file name."""
    path = pathlib.Path(file_name)
    stem_parts = path.stem.split("_")
    if len(stem_parts) != 3:
        raise ValueError(f"Unexpected file name format: {file_name}")
    return stem_parts[-1]


def _get_updated_timestamp(
    context: dagster.SensorEvaluationContext,
    file_attributes: list[sftp_attr.SFTPAttributes],
) -> Union[int, None]:
    logger = context.log
    timestamps = [file.st_mtime for file in file_attributes if file.st_mtime]
    if not timestamps:
        return None
    last_modified_at = max(timestamps)
    logger.debug(f"Last modified at: {last_modified_at}")
    logger.debug(f"Current cursor: {context.cursor}")
    if context.cursor is not None and context.cursor != "":
        sftp_asset_last_updated_at_ms = int(context.cursor)
    else:
        sftp_asset_last_updated_at_ms = 0

    if last_modified_at > sftp_asset_last_updated_at_ms:
        return last_modified_at

    return None
