"""Partition definitions for the Bazaarvoice reviews pipeline."""

import dagster

from .. import _constants

# UTC because the API's LastModificationTime filter is an epoch offset, so day
# boundaries have to be computed in UTC to tile without gaps or overlaps.
daily_partitions_def = dagster.DailyPartitionsDefinition(
    start_date=_constants.PARTITION_START_DATE,
    timezone=_constants.TIMEZONE,
    # Adds today's key, which the four daytime pulls load.
    end_offset=1,
)
