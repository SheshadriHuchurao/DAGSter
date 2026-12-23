"""In this module is what a Metro partition last loaded, and how a delivery
differs from it."""

import hashlib
from typing import Union

import dagster
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    deliveries,
)

# A file's delivered name, size and mtime. Archiving a file keeps all three,
# so only a new or resent file changes it.
Record = tuple[str, Union[int, None], Union[int, None]]

# Files by `deliveries.Delivery.key`.
Files = dict[str, Record]


def loaded_files(
    instance: dagster.DagsterInstance, identifier: str, partition_key: str
) -> Files:
    """The files whose rows the partition holds, empty when it never
    loaded."""
    records = instance.fetch_materializations(
        dagster.AssetRecordsFilter(
            asset_key=dagster.AssetKey(f"{identifier}_snowflake_table"),
            asset_partitions=[partition_key],
        ),
        limit=1,
    ).records
    if not records or records[0].asset_materialization is None:
        return {}
    value = records[0].asset_materialization.metadata.get(
        metro_constants.LOADED_FILES
    )
    if value is None or not isinstance(value.value, dict):
        return {}
    return {
        str(key): (str(record[0]), record[1], record[2])
        for key, record in value.value.items()
        if isinstance(record, (list, tuple)) and len(record) == 3
    }


def as_files(found: list[deliveries.Delivery]) -> Files:
    """A delivery as `loaded_files` records it."""
    return {
        delivery.key: (delivery.file_name, delivery.size, delivery.mtime)
        for delivery in found
    }


def changed(delivered: Files, loaded: Files) -> list[str]:
    """The delivered files that are new or resent since the load."""
    return sorted(
        key for key, record in delivered.items() if loaded.get(key) != record
    )


def orphaned(loaded: Files, present: frozenset[str]) -> list[str]:
    """The loaded files no longer anywhere on the SFTP site."""
    return sorted(set(loaded) - present)


def fingerprint(files: Files) -> str:
    """A digest of a date's files as `changed` compares them, so a new or
    resent file changes the run key and archiving one does not."""
    joined = "\n".join(
        f"{key}\t{file_name}\t{size}\t{mtime}"
        for key, (file_name, size, mtime) in sorted(files.items())
    )
    return hashlib.sha256(joined.encode()).hexdigest()
