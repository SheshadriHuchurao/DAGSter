"""Partition definitions for the Meltwater pipeline."""

from dagster import DailyPartitionsDefinition

from .. import _constants

daily_partitions_def = DailyPartitionsDefinition(
    start_date=_constants.PARTITION_START_DATE,
    # UTC (not the house default America/New_York) so partition boundaries
    # match the tz=UTC sent to the analytics endpoint.
    timezone=_constants.PARTITION_TIMEZONE,
    end_offset=0,
)
