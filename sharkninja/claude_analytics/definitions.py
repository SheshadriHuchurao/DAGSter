"""Dagster definitions for the Claude Analytics project."""

from collections.abc import Iterator
from datetime import timedelta

from dagster import (
    Definitions,
    RunRequest,
    ScheduleEvaluationContext,
    build_schedule_from_partitioned_job,
    schedule,
)
from sharkninja.common import env_id

from . import _constants
from .assets import (
    activity_feed,
    activity_summary,
    chat_project_usage,
    connector_usage,
    cost_report,
    messages_usage_report,
    skill_usage,
    usage_report,
    user_activity,
    workspace_keys,
)
from .jobs import (
    claude_activity_feed_job,
    claude_activity_summary_job,
    claude_chat_project_usage_job,
    claude_connector_usage_job,
    claude_cost_report_job,
    claude_messages_usage_report_job,
    claude_skill_usage_job,
    claude_usage_report_job,
    claude_user_activity_job,
    claude_workspace_keys_job,
)

all_assets = [
    user_activity.claude_user_activity_files,
    user_activity.claude_user_activity_in_s3,
    user_activity.claude_user_activity_snowflake_stage,
    user_activity.claude_load_user_activity_to_snowflake,
    activity_summary.claude_activity_summary_files,
    activity_summary.claude_activity_summary_in_s3,
    activity_summary.claude_activity_summary_snowflake_stage,
    activity_summary.claude_load_activity_summary_to_snowflake,
    chat_project_usage.claude_chat_project_usage_files,
    chat_project_usage.claude_chat_project_usage_in_s3,
    chat_project_usage.claude_chat_project_usage_snowflake_stage,
    chat_project_usage.claude_load_chat_project_usage_to_snowflake,
    skill_usage.claude_skill_usage_files,
    skill_usage.claude_skill_usage_in_s3,
    skill_usage.claude_skill_usage_snowflake_stage,
    skill_usage.claude_load_skill_usage_to_snowflake,
    connector_usage.claude_connector_usage_files,
    connector_usage.claude_connector_usage_in_s3,
    connector_usage.claude_connector_usage_snowflake_stage,
    connector_usage.claude_load_connector_usage_to_snowflake,
    usage_report.claude_usage_report_files,
    usage_report.claude_usage_report_in_s3,
    usage_report.claude_usage_report_snowflake_stage,
    usage_report.claude_load_usage_report_to_snowflake,
    cost_report.claude_cost_report_files,
    cost_report.claude_cost_report_in_s3,
    cost_report.claude_cost_report_snowflake_stage,
    cost_report.claude_load_cost_report_to_snowflake,
    messages_usage_report.claude_messages_usage_report_files,
    messages_usage_report.claude_messages_usage_report_in_s3,
    messages_usage_report.claude_messages_usage_report_snowflake_stage,
    messages_usage_report.claude_load_messages_usage_report_to_snowflake,
    workspace_keys.claude_workspace_keys_files,
    workspace_keys.claude_workspace_keys_in_s3,
    workspace_keys.claude_workspace_keys_snowflake_stage,
    workspace_keys.claude_load_workspace_keys_to_snowflake,
    activity_feed.claude_activity_feed_files,
    activity_feed.claude_activity_feed_in_s3,
    activity_feed.claude_activity_feed_snowflake_stage,
    activity_feed.claude_load_activity_feed_to_snowflake,
]

all_jobs = [
    claude_user_activity_job,
    claude_activity_summary_job,
    claude_chat_project_usage_job,
    claude_skill_usage_job,
    claude_connector_usage_job,
    claude_usage_report_job,
    claude_cost_report_job,
    claude_messages_usage_report_job,
    claude_workspace_keys_job,
    claude_activity_feed_job,
]

claude_user_activity_schedule = build_schedule_from_partitioned_job(
    name="claude_user_activity_schedule",
    job=claude_user_activity_job,
    hour_of_day=4,
    minute_of_hour=0,
    default_status=env_id.default_schedule_status,
)

claude_activity_summary_schedule = build_schedule_from_partitioned_job(
    name="claude_activity_summary_schedule",
    job=claude_activity_summary_job,
    hour_of_day=4,
    minute_of_hour=5,
    default_status=env_id.default_schedule_status,
)

claude_chat_project_usage_schedule = build_schedule_from_partitioned_job(
    name="claude_chat_project_usage_schedule",
    job=claude_chat_project_usage_job,
    hour_of_day=4,
    minute_of_hour=10,
    default_status=env_id.default_schedule_status,
)

claude_skill_usage_schedule = build_schedule_from_partitioned_job(
    name="claude_skill_usage_schedule",
    job=claude_skill_usage_job,
    hour_of_day=4,
    minute_of_hour=15,
    default_status=env_id.default_schedule_status,
)

claude_connector_usage_schedule = build_schedule_from_partitioned_job(
    name="claude_connector_usage_schedule",
    job=claude_connector_usage_job,
    hour_of_day=4,
    minute_of_hour=20,
    default_status=env_id.default_schedule_status,
)


@schedule(
    name="claude_usage_report_schedule",
    cron_schedule="25 4 * * *",
    job=claude_usage_report_job,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def claude_usage_report_schedule(
    context: ScheduleEvaluationContext,
) -> Iterator[RunRequest]:
    """Schedule re-running the last 3 partitions on every tick to overwrite late-settling data."""
    scheduled_date = context.scheduled_execution_time.date()
    for offset in (1, 2, 3):
        target_date = scheduled_date - timedelta(days=offset)
        partition_key = target_date.strftime(_constants.DATE_FORMAT)
        yield RunRequest(
            partition_key=partition_key,
            run_key=f"{scheduled_date.isoformat()}_{partition_key}",
        )


@schedule(
    name="claude_cost_report_schedule",
    cron_schedule="30 4 * * *",
    job=claude_cost_report_job,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def claude_cost_report_schedule(
    context: ScheduleEvaluationContext,
) -> Iterator[RunRequest]:
    """Re-run the last 3 partitions each tick to overwrite late-settling cost data."""
    scheduled_date = context.scheduled_execution_time.date()
    for offset in (1, 2, 3):
        target_date = scheduled_date - timedelta(days=offset)
        partition_key = target_date.strftime(_constants.DATE_FORMAT)
        yield RunRequest(
            partition_key=partition_key,
            run_key=f"{scheduled_date.isoformat()}_{partition_key}",
        )


@schedule(
    name="claude_messages_usage_report_schedule",
    cron_schedule="35 4 * * *",
    job=claude_messages_usage_report_job,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def claude_messages_usage_report_schedule(
    context: ScheduleEvaluationContext,
) -> Iterator[RunRequest]:
    """Re-run the last 3 partitions each tick to overwrite late-settling per-user token data."""
    scheduled_date = context.scheduled_execution_time.date()
    for offset in (1, 2, 3):
        target_date = scheduled_date - timedelta(days=offset)
        partition_key = target_date.strftime(_constants.DATE_FORMAT)
        yield RunRequest(
            partition_key=partition_key,
            run_key=f"{scheduled_date.isoformat()}_{partition_key}",
        )


@schedule(
    name="claude_activity_feed_schedule",
    cron_schedule="40 4 * * *",
    job=claude_activity_feed_job,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def claude_activity_feed_schedule(
    context: ScheduleEvaluationContext,
) -> Iterator[RunRequest]:
    """Re-run the last 3 partitions each tick to capture late-arriving activities."""
    scheduled_date = context.scheduled_execution_time.date()
    for offset in (1, 2, 3):
        target_date = scheduled_date - timedelta(days=offset)
        partition_key = target_date.strftime(_constants.DATE_FORMAT)
        yield RunRequest(
            partition_key=partition_key,
            run_key=f"{scheduled_date.isoformat()}_{partition_key}",
        )


@schedule(
    name="claude_workspace_keys_schedule",
    cron_schedule="55 3 * * *",
    job=claude_workspace_keys_job,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def claude_workspace_keys_schedule(
    context: ScheduleEvaluationContext,
) -> RunRequest:
    """Daily refresh of the current org workspace keys snapshot."""
    return RunRequest(
        run_key=context.scheduled_execution_time.date().isoformat()
    )


all_schedules = [
    claude_workspace_keys_schedule,
    claude_user_activity_schedule,
    claude_activity_summary_schedule,
    claude_chat_project_usage_schedule,
    claude_skill_usage_schedule,
    claude_connector_usage_schedule,
    claude_usage_report_schedule,
    claude_cost_report_schedule,
    claude_messages_usage_report_schedule,
    claude_activity_feed_schedule,
]

defs = Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
)
