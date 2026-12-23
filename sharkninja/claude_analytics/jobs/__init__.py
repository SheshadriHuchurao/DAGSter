"""Jobs for the Claude Analytics pipeline."""

from dagster import define_asset_job

from ..partitions import daily_partitions_def, usage_report_partitions_def

# pylint: disable=assignment-from-no-return
claude_user_activity_job = define_asset_job(
    name="claude_user_activity_job",
    selection=[
        "claude_user_activity_files",
        "claude_user_activity_in_s3",
        "claude_user_activity_snowflake_stage",
        "claude_load_user_activity_to_snowflake",
    ],
    partitions_def=daily_partitions_def,
)

claude_activity_summary_job = define_asset_job(
    name="claude_activity_summary_job",
    selection=[
        "claude_activity_summary_files",
        "claude_activity_summary_in_s3",
        "claude_activity_summary_snowflake_stage",
        "claude_load_activity_summary_to_snowflake",
    ],
    partitions_def=daily_partitions_def,
)

claude_chat_project_usage_job = define_asset_job(
    name="claude_chat_project_usage_job",
    selection=[
        "claude_chat_project_usage_files",
        "claude_chat_project_usage_in_s3",
        "claude_chat_project_usage_snowflake_stage",
        "claude_load_chat_project_usage_to_snowflake",
    ],
    partitions_def=daily_partitions_def,
)

claude_skill_usage_job = define_asset_job(
    name="claude_skill_usage_job",
    selection=[
        "claude_skill_usage_files",
        "claude_skill_usage_in_s3",
        "claude_skill_usage_snowflake_stage",
        "claude_load_skill_usage_to_snowflake",
    ],
    partitions_def=daily_partitions_def,
)

claude_connector_usage_job = define_asset_job(
    name="claude_connector_usage_job",
    selection=[
        "claude_connector_usage_files",
        "claude_connector_usage_in_s3",
        "claude_connector_usage_snowflake_stage",
        "claude_load_connector_usage_to_snowflake",
    ],
    partitions_def=daily_partitions_def,
)

claude_usage_report_job = define_asset_job(
    name="claude_usage_report_job",
    selection=[
        "claude_usage_report_files",
        "claude_usage_report_in_s3",
        "claude_usage_report_snowflake_stage",
        "claude_load_usage_report_to_snowflake",
    ],
    partitions_def=usage_report_partitions_def,
)

claude_cost_report_job = define_asset_job(
    name="claude_cost_report_job",
    selection=[
        "claude_cost_report_files",
        "claude_cost_report_in_s3",
        "claude_cost_report_snowflake_stage",
        "claude_load_cost_report_to_snowflake",
    ],
    partitions_def=usage_report_partitions_def,
)

claude_messages_usage_report_job = define_asset_job(
    name="claude_messages_usage_report_job",
    selection=[
        "claude_messages_usage_report_files",
        "claude_messages_usage_report_in_s3",
        "claude_messages_usage_report_snowflake_stage",
        "claude_load_messages_usage_report_to_snowflake",
    ],
    partitions_def=usage_report_partitions_def,
)

claude_activity_feed_job = define_asset_job(
    name="claude_activity_feed_job",
    selection=[
        "claude_activity_feed_files",
        "claude_activity_feed_in_s3",
        "claude_activity_feed_snowflake_stage",
        "claude_load_activity_feed_to_snowflake",
    ],
    partitions_def=usage_report_partitions_def,
)

claude_workspace_keys_job = define_asset_job(
    name="claude_workspace_keys_job",
    selection=[
        "claude_workspace_keys_files",
        "claude_workspace_keys_in_s3",
        "claude_workspace_keys_snowflake_stage",
        "claude_load_workspace_keys_to_snowflake",
    ],
)

# pylint: enable=assignment-from-no-return
