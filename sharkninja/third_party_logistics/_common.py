"""This module contains code shared across this package."""

import dagster

barrett_partitions_def = dagster.DynamicPartitionsDefinition(name="timestamps")
