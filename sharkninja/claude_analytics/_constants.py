"""Constants for the Claude Analytics project."""

from typing import Final

GROUP_NAME: Final = "claude_analytics"
SCHEMA_NAME: Final = "CLAUDE_ANALYTICS"

# Snowflake table and stage names
USER_ACTIVITY_TABLE: Final = f"{SCHEMA_NAME}.USER_ACTIVITY"
USER_ACTIVITY_STAGE: Final = f"{SCHEMA_NAME}.USER_ACTIVITY_STAGE"
ACTIVITY_SUMMARY_TABLE: Final = f"{SCHEMA_NAME}.ACTIVITY_SUMMARY"
ACTIVITY_SUMMARY_STAGE: Final = f"{SCHEMA_NAME}.ACTIVITY_SUMMARY_STAGE"
CHAT_PROJECT_USAGE_TABLE: Final = f"{SCHEMA_NAME}.CHAT_PROJECT_USAGE"
CHAT_PROJECT_USAGE_STAGE: Final = f"{SCHEMA_NAME}.CHAT_PROJECT_USAGE_STAGE"
SKILL_USAGE_TABLE: Final = f"{SCHEMA_NAME}.SKILL_USAGE"
SKILL_USAGE_STAGE: Final = f"{SCHEMA_NAME}.SKILL_USAGE_STAGE"
CONNECTOR_USAGE_TABLE: Final = f"{SCHEMA_NAME}.CONNECTOR_USAGE"
CONNECTOR_USAGE_STAGE: Final = f"{SCHEMA_NAME}.CONNECTOR_USAGE_STAGE"
USAGE_REPORT_TABLE: Final = f"{SCHEMA_NAME}.USAGE_REPORT"
USAGE_REPORT_STAGE: Final = f"{SCHEMA_NAME}.USAGE_REPORT_STAGE"
COST_REPORT_TABLE: Final = f"{SCHEMA_NAME}.COST_REPORT"
COST_REPORT_STAGE: Final = f"{SCHEMA_NAME}.COST_REPORT_STAGE"
MESSAGES_USAGE_REPORT_TABLE: Final = f"{SCHEMA_NAME}.MESSAGES_USAGE_REPORT"
MESSAGES_USAGE_REPORT_STAGE: Final = (
    f"{SCHEMA_NAME}.MESSAGES_USAGE_REPORT_STAGE"
)
WORKSPACE_KEYS_TABLE: Final = f"{SCHEMA_NAME}.WORKSPACE_KEYS"
WORKSPACE_KEYS_STAGE: Final = f"{SCHEMA_NAME}.WORKSPACE_KEYS_STAGE"
ACTIVITY_FEED_TABLE: Final = f"{SCHEMA_NAME}.ACTIVITY_FEED"
ACTIVITY_FEED_STAGE: Final = f"{SCHEMA_NAME}.ACTIVITY_FEED_STAGE"

# S3 paths
S3_PREFIX_USER_ACTIVITY: Final = "claude_analytics/user_activity"
S3_PREFIX_ACTIVITY_SUMMARY: Final = "claude_analytics/activity_summary"
S3_PREFIX_CHAT_PROJECT_USAGE: Final = "claude_analytics/chat_project_usage"
S3_PREFIX_SKILL_USAGE: Final = "claude_analytics/skill_usage"
S3_PREFIX_CONNECTOR_USAGE: Final = "claude_analytics/connector_usage"
S3_PREFIX_USAGE_REPORT: Final = "claude_analytics/usage_report"
S3_PREFIX_COST_REPORT: Final = "claude_analytics/cost_report"
S3_PREFIX_MESSAGES_USAGE_REPORT: Final = (
    "claude_analytics/messages_usage_report"
)
S3_PREFIX_WORKSPACE_KEYS: Final = "claude_analytics/workspace_keys"
S3_PREFIX_ACTIVITY_FEED: Final = "claude_analytics/activity_feed"

# Local directories for temporary JSON files
LOCAL_DIR: Final = "claude_analytics_user_activity"
LOCAL_DIR_ACTIVITY_SUMMARY: Final = "claude_analytics_activity_summary"
LOCAL_DIR_CHAT_PROJECT_USAGE: Final = "claude_analytics_chat_project_usage"
LOCAL_DIR_SKILL_USAGE: Final = "claude_analytics_skill_usage"
LOCAL_DIR_CONNECTOR_USAGE: Final = "claude_analytics_connector_usage"
LOCAL_DIR_USAGE_REPORT: Final = "claude_analytics_usage_report"
LOCAL_DIR_COST_REPORT: Final = "claude_analytics_cost_report"
LOCAL_DIR_MESSAGES_USAGE_REPORT: Final = (
    "claude_analytics_messages_usage_report"
)
LOCAL_DIR_WORKSPACE_KEYS: Final = "claude_analytics_workspace_keys"
LOCAL_DIR_ACTIVITY_FEED: Final = "claude_analytics_activity_feed"

# API configuration
API_BASE_URL: Final = "https://api.anthropic.com"
USERS_ENDPOINT: Final = f"{API_BASE_URL}/v1/organizations/analytics/users"
SUMMARIES_ENDPOINT: Final = (
    f"{API_BASE_URL}/v1/organizations/analytics/summaries"
)
PROJECTS_ENDPOINT: Final = (
    f"{API_BASE_URL}/v1/organizations/analytics/apps/chat/projects"
)
SKILLS_ENDPOINT: Final = f"{API_BASE_URL}/v1/organizations/analytics/skills"
CONNECTORS_ENDPOINT: Final = (
    f"{API_BASE_URL}/v1/organizations/analytics/connectors"
)
USAGE_REPORT_ENDPOINT: Final = (
    f"{API_BASE_URL}/v1/organizations/analytics/usage_report"
)
# Admin API endpoints — require CLAUDE_ADMIN_API_KEY + anthropic-version header.
COST_REPORT_ENDPOINT: Final = f"{API_BASE_URL}/v1/organizations/cost_report"
MESSAGES_USAGE_REPORT_ENDPOINT: Final = (
    f"{API_BASE_URL}/v1/organizations/usage_report/messages"
)
# Anthropic's endpoint is /api_keys; we surface these as WORKSPACE_KEYS internally.
# Do not change this URL to match the table name — "api_keys" would be
# misleading alongside infrastructure API keys.
WORKSPACE_KEYS_ENDPOINT: Final = f"{API_BASE_URL}/v1/organizations/api_keys"
# Compliance API — Activity Feed. Reached by a key carrying the
# read:compliance_activities scope (the org Admin key works for the feed).
# Documented examples send x-api-key only (no anthropic-version header).
ACTIVITIES_ENDPOINT: Final = f"{API_BASE_URL}/v1/compliance/activities"
ANTHROPIC_VERSION: Final = "2023-06-01"
PAGE_SIZE: Final = 1000
# Activity Feed allows up to 5000 per page; 1000 keeps page files manageable.
ACTIVITY_FEED_PAGE_SIZE: Final = 1000
DATE_FORMAT: Final = "%Y-%m-%d"

# Partition configuration
PARTITION_START_DATE: Final = "2026-01-01"

# Schedule
TIMEZONE: Final = "America/New_York"
