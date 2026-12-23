"""This module contains code shared across this subpackage."""

import dagster

partitions_def = dagster.DynamicPartitionsDefinition(name="file_name")
