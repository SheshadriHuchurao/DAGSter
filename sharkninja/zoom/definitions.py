"""In this module is an object which contains the Zoom Dagster definitions."""

import datetime
from typing import Final

import dagster
from sharkninja.common import env_id, utils
from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import (
    agent_performance,
    agent_status,
    business_hour,
    disposition,
    engagement,
    engagement_event,
    engagement_log,
    engagement_report,
    engagement_transcript,
    flow,
    flow_performance,
    interaction,
    interaction_detail,
    journey,
    operation_log,
    outbound_dialer_performance,
    queue,
    queue_performance,
    recording,
    recording_transcript,
    survey,
    system_status,
    time_sheet,
    user_profile,
    user_queue,
    user_skill,
    variable_log,
    voice_call,
)

_asset_loader = utils.AssetLoader(_constants.ZOOM)
_agent_performance_assets = _asset_loader.load(agent_performance)
_engagement_log_assets = _asset_loader.load(engagement_log)
_engagement_report_assets = _asset_loader.load(engagement_report)
_engagement_assets = _asset_loader.load(engagement)
_engagement_transcript_assets = _asset_loader.load(engagement_transcript)
_flow_performance_assets = _asset_loader.load(flow_performance)
_journey_assets = _asset_loader.load(journey)
_operation_log_assets = _asset_loader.load(operation_log)
_outbound_dialer_performance_assets = _asset_loader.load(
    outbound_dialer_performance
)
_queue_performance_assets = _asset_loader.load(queue_performance)
_survey_assets = _asset_loader.load(survey)
_event_assets = _asset_loader.load(engagement_event)
_engagement_train_assets = [
    *_engagement_report_assets,
    *_engagement_assets,
    *_survey_assets,
    *_event_assets,
]
_time_sheet_assets = _asset_loader.load(time_sheet)
_recording_assets = _asset_loader.load(recording)
_recording_transcript_assets = _asset_loader.load(recording_transcript)
_agent_status_assets = _asset_loader.load(agent_status)
_voice_call_assets = _asset_loader.load(voice_call)
_interaction_assets = _asset_loader.load(interaction)
_interaction_detail_assets = _asset_loader.load(interaction_detail)
_interaction_train_assets = [
    *_interaction_assets,
    *_interaction_detail_assets,
]
_user_profile_assets = _asset_loader.load(user_profile)
_user_skill_assets = _asset_loader.load(user_skill)
_user_queue_assets = _asset_loader.load(user_queue)
_user_train_assets = [
    *_user_profile_assets,
    *_user_skill_assets,
    *_user_queue_assets,
]
_variable_log_assets = _asset_loader.load(variable_log)
_queue_assets = _asset_loader.load(queue)
_flow_assets = _asset_loader.load(flow)
_disposition_assets = _asset_loader.load(disposition)
_system_status_assets = _asset_loader.load(system_status)
_business_hour_assets = _asset_loader.load(business_hour)
# The contact-center configuration data sets are current-state
# snapshots of independent endpoints: unlike the `*_train` bundles,
# which exist because a child endpoint needs its parent's ID list, no
# data flows between these. Each therefore gets its own job, matching
# the other independent data sets in this module.
#
# Every one of these endpoints is authorized and its response has been
# verified field by field against a real payload, so each gets a cron.
# The closure-set and address-book data sets are held back until their
# Zoom scopes are granted.


def _define_asset_job(
    job_name: str,
    assets: list[dagster.AssetsDefinition],
    add_retry_policy: bool = False,
) -> (
    dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
):
    retry_policy = (
        _constants.DEFAULT_RETRY_POLICY if add_retry_policy else None
    )
    full_job_name = f"{_constants.ZOOM}_{job_name}"
    return dagster.define_asset_job(
        name=full_job_name,
        selection=assets,
        tags={"domain": "zoom"},
        op_retry_policy=retry_policy,
    )


_agent_performance_job = _define_asset_job(
    "agent_performance",
    _agent_performance_assets,
    add_retry_policy=True,
)
_engagement_log_job = _define_asset_job(
    "engagement_log",
    _engagement_log_assets,
    add_retry_policy=True,
)
_engagement_train_job = _define_asset_job(
    "engagement_train", _engagement_train_assets, add_retry_policy=True
)
_engagement_transcript_job = _define_asset_job(
    "engagement_transcript",
    _engagement_transcript_assets,
    add_retry_policy=True,
)
_flow_performance_job = _define_asset_job(
    "flow_performance",
    _flow_performance_assets,
    add_retry_policy=True,
)
_journey_job = _define_asset_job(
    "journey",
    _journey_assets,
    add_retry_policy=True,
)
_time_sheet_job = _define_asset_job("time_sheet", _time_sheet_assets)
_recording_job = _define_asset_job("recording", _recording_assets)
_recording_transcript_job = _define_asset_job(
    "recording_transcript", _recording_transcript_assets
)
_agent_status_job = _define_asset_job("agent_status", _agent_status_assets)
_voice_call_job = _define_asset_job("voice_call", _voice_call_assets)
_interaction_train_job = _define_asset_job(
    "interaction_train", _interaction_train_assets, add_retry_policy=True
)
_user_train_job = _define_asset_job("user_train", _user_train_assets)
_variable_log_job = _define_asset_job("variable_log", _variable_log_assets)
_queue_job = _define_asset_job("queue", _queue_assets, add_retry_policy=True)
_flow_job = _define_asset_job("flow", _flow_assets, add_retry_policy=True)
_disposition_job = _define_asset_job(
    "disposition", _disposition_assets, add_retry_policy=True
)
_system_status_job = _define_asset_job(
    "system_status", _system_status_assets, add_retry_policy=True
)
_business_hour_job = _define_asset_job(
    "business_hour", _business_hour_assets, add_retry_policy=True
)
_operation_log_job = _define_asset_job(
    "operation_log",
    _operation_log_assets,
    add_retry_policy=True,
)
_outbound_dialer_performance_job = _define_asset_job(
    "outbound_dialer_performance",
    _outbound_dialer_performance_assets,
    add_retry_policy=True,
)
_queue_performance_job = _define_asset_job(
    "queue_performance",
    _queue_performance_assets,
    add_retry_policy=True,
)


_agent_performance_schedule = dagster.build_schedule_from_partitioned_job(
    _agent_performance_job,
    name=_agent_performance_job.name,
    minute_of_hour=5,
    hour_of_day=6,
    default_status=env_id.default_schedule_status,
)
_engagement_log_schedule = dagster.build_schedule_from_partitioned_job(
    _engagement_log_job,
    name=_engagement_log_job.name,
    minute_of_hour=10,
    hour_of_day=6,
    default_status=env_id.default_schedule_status,
)
_engagement_train_schedule = dagster.build_schedule_from_partitioned_job(
    _engagement_train_job,
    name=_engagement_train_job.name,
    hour_of_day=1,
    default_status=env_id.default_schedule_status,
)
_engagement_transcript_schedule = dagster.build_schedule_from_partitioned_job(
    _engagement_transcript_job,
    name=_engagement_transcript_job.name,
    hour_of_day=3,
    default_status=env_id.default_schedule_status,
)
_flow_performance_schedule = dagster.build_schedule_from_partitioned_job(
    _flow_performance_job,
    name=_flow_performance_job.name,
    minute_of_hour=15,
    hour_of_day=6,
    default_status=env_id.default_schedule_status,
)
_journey_schedule = dagster.build_schedule_from_partitioned_job(
    _journey_job,
    name=_journey_job.name,
    minute_of_hour=30,
    hour_of_day=6,
    default_status=env_id.default_schedule_status,
)
_time_sheet_schedule = dagster.build_schedule_from_partitioned_job(
    _time_sheet_job,
    name=_time_sheet_job.name,
    hour_of_day=2,
    default_status=env_id.default_schedule_status,
)
_recording_schedule = dagster.build_schedule_from_partitioned_job(
    _recording_job,
    name=_recording_job.name,
    minute_of_hour=10,
    hour_of_day=2,
    default_status=env_id.default_schedule_status,
)
_agent_status_schedule = dagster.build_schedule_from_partitioned_job(
    _agent_status_job,
    name=_agent_status_job.name,
    minute_of_hour=20,
    hour_of_day=2,
    default_status=env_id.default_schedule_status,
)
_voice_call_schedule = dagster.build_schedule_from_partitioned_job(
    _voice_call_job,
    name=_voice_call_job.name,
    minute_of_hour=50,
    hour_of_day=2,
    default_status=env_id.default_schedule_status,
)
_interaction_train_schedule = dagster.build_schedule_from_partitioned_job(
    _interaction_train_job,
    name=_interaction_train_job.name,
    hour_of_day=7,
    default_status=env_id.default_schedule_status,
)
_user_train_schedule = dagster.ScheduleDefinition(
    name=_user_train_job.name,
    cron_schedule="0 4 * * *",
    job=_user_train_job,
    default_status=env_id.default_schedule_status,
)
_operation_log_schedule = dagster.build_schedule_from_partitioned_job(
    _operation_log_job,
    name=_operation_log_job.name,
    minute_of_hour=35,
    hour_of_day=6,
    default_status=env_id.default_schedule_status,
)
_outbound_dialer_performance_schedule = (
    dagster.build_schedule_from_partitioned_job(
        _outbound_dialer_performance_job,
        name=_outbound_dialer_performance_job.name,
        minute_of_hour=20,
        hour_of_day=6,
        default_status=env_id.default_schedule_status,
    )
)
_queue_performance_schedule = dagster.build_schedule_from_partitioned_job(
    _queue_performance_job,
    name=_queue_performance_job.name,
    minute_of_hour=25,
    hour_of_day=6,
    default_status=env_id.default_schedule_status,
)
_variable_log_schedule = dagster.build_schedule_from_partitioned_job(
    _variable_log_job,
    name=_variable_log_job.name,
    minute_of_hour=10,
    hour_of_day=4,
    default_status=env_id.default_schedule_status,
)
# Every configuration data set's job is listed here with its cron, so
# the schedules are derived from one table rather than declared
# separately. A data set added without a cron gets a job and no
# schedule, which is how one whose endpoint is not yet authorized is
# carried without failing a run every night.
_CONFIG_JOBS: Final = (
    _queue_job,
    _flow_job,
    _disposition_job,
    _system_status_job,
    _business_hour_job,
)
_CONFIG_SCHEDULES: Final = [
    dagster.ScheduleDefinition(
        name=job.name,
        cron_schedule=_constants.CONFIG_SCHEDULE_CRON,
        job=job,
        default_status=env_id.default_schedule_status,
    )
    for job in _CONFIG_JOBS
]


@dagster.schedule(
    cron_schedule="0 5 * * *",
    job=_engagement_train_job,
    name=f"{_engagement_train_job.name}_farther_back",
    default_status=env_id.default_schedule_status,
)
def _engagement_train_farther_back_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest:
    # Assume that an engagement starts at 2025-02-23 23:59. The
    # engagement belongs to the partition 2025-02-23. Suppose that the
    # engagement remains open for 26 hours. The engagement is closed at
    # 2025-02-25 01:59. Suppose further that some of the engagement's
    # data is not available thru the API until 2 hours after the
    # engagement is closed. The data is not available thru the API until
    # 2025-02-25 03:59.
    #
    # Thus the data for the partition 2025-02-23 should be collected
    # again on 2025-02-26.
    earlier_time = context.scheduled_execution_time - datetime.timedelta(
        days=2
    )
    daily_partition_def = dagster.DailyPartitionsDefinition(
        start_date="2024-07-09",
        end_date=earlier_time,
    )
    partition_key = daily_partition_def.get_last_partition_key()
    return dagster.RunRequest(partition_key=partition_key)


@dagster.schedule(
    cron_schedule="0 6 * * *",
    job=_engagement_transcript_job,
    name=f"{_engagement_transcript_job.name}_farther_back",
    default_status=env_id.default_schedule_status,
)
def _engagement_transcript_farther_back_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest:
    # Some engagements can remain open for up to 3 days. Since the
    # engagement_transcript job depends on engagement data being available,
    # we run with a 3-day offset to ensure all engagements have been
    # closed and their data is available for transcript processing.
    #
    # For example, an engagement starting on 2025-02-23 might not be
    # closed until 2025-02-26, and transcripts might not be available
    # until after closure. Running on 2025-02-27 ensures we capture
    # all transcripts for the 2025-02-23 partition.
    earlier_time = context.scheduled_execution_time - datetime.timedelta(
        days=4
    )
    daily_partition_def = dagster.DailyPartitionsDefinition(
        start_date="2024-07-09",
        end_date=earlier_time,
    )
    partition_key = daily_partition_def.get_last_partition_key()
    return dagster.RunRequest(partition_key=partition_key)


@dagster.run_status_sensor(
    run_status=dagster.DagsterRunStatus.SUCCESS,
    monitored_jobs=[_recording_job],
    request_job=_recording_transcript_job,
    default_status=env_id.default_sensor_status,
)
def zoom_recording_transcript_sensor(
    context: dagster.RunStatusSensorContext,
) -> dagster.RunRequest:
    """Kicks off the recording-transcript job."""
    return dagster.RunRequest(partition_key=context.partition_key)


defs = dagster.Definitions(
    assets=[
        *_agent_performance_assets,
        *_engagement_log_assets,
        *_engagement_train_assets,
        *_engagement_transcript_assets,
        *_flow_performance_assets,
        *_journey_assets,
        *_time_sheet_assets,
        *_recording_assets,
        *_recording_transcript_assets,
        *_agent_status_assets,
        *_voice_call_assets,
        *_interaction_train_assets,
        *_user_train_assets,
        *_operation_log_assets,
        *_outbound_dialer_performance_assets,
        *_queue_performance_assets,
        *_variable_log_assets,
        *_queue_assets,
        *_flow_assets,
        *_disposition_assets,
        *_system_status_assets,
        *_business_hour_assets,
    ],
    resources={
        "zoom_resource": _zoom_api.Resource(
            account_id=dagster.EnvVar("ZOOM_ACCOUNT_ID"),
            client_id=dagster.EnvVar("ZOOM_CLIENT_ID"),
            client_secret=dagster.EnvVar("ZOOM_CLIENT_SECRET"),
        )
    },
    jobs=[
        _agent_performance_job,
        _engagement_log_job,
        _engagement_train_job,
        _engagement_transcript_job,
        _flow_performance_job,
        _journey_job,
        _time_sheet_job,
        _recording_job,
        _recording_transcript_job,
        _agent_status_job,
        _voice_call_job,
        _interaction_train_job,
        _user_train_job,
        _operation_log_job,
        _outbound_dialer_performance_job,
        _queue_performance_job,
        _variable_log_job,
        _queue_job,
        _flow_job,
        _disposition_job,
        _system_status_job,
        _business_hour_job,
    ],
    schedules=[
        _agent_performance_schedule,
        _engagement_log_schedule,
        _engagement_train_schedule,
        _engagement_transcript_schedule,
        _flow_performance_schedule,
        _journey_schedule,
        _time_sheet_schedule,
        _recording_schedule,
        _agent_status_schedule,
        _voice_call_schedule,
        _interaction_train_schedule,
        _user_train_schedule,
        _engagement_train_farther_back_schedule,
        _engagement_transcript_farther_back_schedule,
        _operation_log_schedule,
        _outbound_dialer_performance_schedule,
        _queue_performance_schedule,
        _variable_log_schedule,
        *_CONFIG_SCHEDULES,
    ],
    sensors=[
        zoom_recording_transcript_sensor,
    ],
)
