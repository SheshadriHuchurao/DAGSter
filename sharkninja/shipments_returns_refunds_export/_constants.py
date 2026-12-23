"""Constants for the shipments, returns, and refunds export module."""

from typing import Final

DOMAIN: Final = "shipments_returns_refunds_export"
SCHEDULE_CRON: Final = "0 22 * * 0"  # Weekly on Sunday at 10pm UTC
TIMEZONE: Final = "UTC"
DEFAULT_FILE_FORMAT: Final = "txt"
