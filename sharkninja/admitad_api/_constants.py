"""Constants for the Admitad API project."""

from typing import Final

GROUP_NAME: Final = "admitad_api"
SCHEMA_NAME: Final = "ADMITAD"

# Snowflake table and stage names
ACTIONS_TABLE: Final = f"{SCHEMA_NAME}.ACTIONS_REPORT"
ACTIONS_STAGE: Final = f"{SCHEMA_NAME}.ADMITAD_ACTIONS_STAGE"

# S3 paths
S3_PREFIX: Final = "admitad_api/actions"

# Local directory for temporary JSON files
LOCAL_DIR: Final = "admitad_api_actions"

# API configuration
API_BASE_URL: Final = "https://api.admitad.com"
TOKEN_URL: Final = f"{API_BASE_URL}/token/"
SCOPE: Final = "advertiser_statistics"
PAGE_SIZE: Final = 500
DATE_FORMAT: Final = "%d.%m.%Y"
LOOKBACK_DAYS: Final = 30

# Schedule
SCHEDULE_CRON: Final = "0 7 * * *"
TIMEZONE: Final = "America/New_York"
