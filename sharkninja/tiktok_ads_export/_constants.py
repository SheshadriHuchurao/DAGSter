"""Constants for the TikTok Ads export module."""

from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("tiktok_ads_export")
GROUP_NAME: Final = str(DOMAIN)
SCHEDULE_CRON: Final = "0 * * * *"
TIMEZONE: Final = "America/New_York"
RUN_HOUR_TAG: Final = "tiktok_ads_export/run_hour"
BUCKET: Final = "sn-prod-kyra-data"

AD_HISTORY_SOURCE_TABLE: Final = "RAW.TIKTOK_ADS.AD_HISTORY"
AD_HISTORY_S3_PREFIX: Final = "tiktok_ads/ad_history"
AD_HISTORY_SQL_FILE: Final = "ad_history.sql"

AD_REPORT_HOURLY_SOURCE_TABLE: Final = "RAW.TIKTOK_ADS.AD_REPORT_HOURLY"
AD_REPORT_HOURLY_S3_PREFIX: Final = "tiktok_ads/ad_report_hourly"
AD_REPORT_HOURLY_SQL_FILE: Final = "ad_report_hourly.sql"
