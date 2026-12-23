"""Constants for Zoom Contact Center historical engagement processing."""

from typing import Final

BASE_URL = "https://api.zoom.us/v2"
MAX_PAGE_SIZE = 100  # max allowed by Zoom contact center API
START_DATE = "2024-01-01"
ZOOM_CONTACT_CENTER_V2_SCHEMA = "ZOOM_CONTACT_CENTER_V2"
ZOOM_FILE_FORMAT_NAME = "ZOOM_CONTACT_CENTER_CSV"

ZOOM_HISTORIC_AGENT_TIMECARD_TABLE = "ZOOM_HISTORIC_AGENT_TIMECARD"
ZOOM_HISTORIC_ENGAGEMENT_TABLE = "ZOOM_HISTORIC_ENGAGEMENT"

END_POINTS = {
    "historical_engagement": "contact_center/analytics/dataset/historical/engagement",
    "agent_timecard": "contact_center/analytics/dataset/historical/agent_timecard",
}


HISTORICAL_ENGAGEMENT_FIELD_NAMES: Final = {
    "start_time": "TIMESTAMP_TZ",
    "end_time": "TIMESTAMP_TZ",
    "engagement_id": "VARCHAR",
    "direction": "VARCHAR",
    "enter_channel": "VARCHAR",
    "enter_channel_source": "VARCHAR",
    "channels": "VARIANT",
    "dnis": "VARCHAR",
    "ani": "VARCHAR",
    "caller_id": "VARCHAR",
    "consumer": "VARIANT",
    "queues": "VARIANT",
    "users": "VARIANT",
    "teams": "VARIANT",
    "duration": "VARCHAR",
    "handle_duration": "VARCHAR",
    "conversation_duration": "VARCHAR",
    "hold_count": "VARCHAR",
    "hold_duration": "VARCHAR",
    "warm_transfer_initiated_count": "VARCHAR",
    "warm_transfer_completed_count": "VARCHAR",
    "warm_transfer_duration": "VARCHAR",
    "direct_transfer_count": "VARCHAR",
    "transfer_initiated_count": "VARCHAR",
    "transfer_completed_count": "VARCHAR",
    "warm_conference_count": "VARCHAR",
    "warm_conference_duration": "VARCHAR",
    "conference_count": "VARCHAR",
    "conference_duration": "VARCHAR",
    "wrap_up_duration": "VARCHAR",
    "abandoned_count": "VARCHAR",
    "source_file_name": "VARCHAR",
    "ingested_at": "TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()",
}

HISTORICAL_AGENT_TIMECARD_FIELD_NAMES: Final = {
    "users": "VARIANT",
    "source_file_name": "VARCHAR",
    "ingested_at": "TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()",
}
