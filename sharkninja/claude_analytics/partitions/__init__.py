"""Partition definitions for the Claude Analytics pipeline."""

from dagster import DailyPartitionsDefinition

from .. import _constants

daily_partitions_def = DailyPartitionsDefinition(
    start_date=_constants.PARTITION_START_DATE,
    timezone=_constants.TIMEZONE,
    end_offset=-3,
)

usage_report_partitions_def = DailyPartitionsDefinition(
    start_date=_constants.PARTITION_START_DATE,
    timezone="UTC",  # Anthropic snaps usage buckets to UTC day boundaries
    end_offset=0,
)
