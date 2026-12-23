"""In this module are tests for what a Metro partition last loaded."""

import pathlib
from typing import Final
from unittest import mock

import dagster
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    deliveries,
    loads,
)

_FILE: Final = deliveries.Delivery(
    "B#5.csv", pathlib.Path("/metro/CycleCount/B#5.csv"), 7, 1_700_000_000
)


def _instance(records: list[mock.Mock]) -> mock.Mock:
    """A Dagster instance whose materialization lookup returns `records`."""
    instance = mock.Mock()
    instance.fetch_materializations.return_value = mock.Mock(records=records)
    return instance


def test_a_partition_never_loaded_has_no_files() -> None:
    """Tests an unloaded partition reads as empty, not an error."""
    assert not loads.loaded_files(_instance([]), "metro_x", "2026-06-12")


def test_the_last_load_is_read_from_its_metadata() -> None:
    """Tests the newest materialization of the table's partition is read."""
    record = mock.Mock()
    record.asset_materialization.metadata = {
        metro_constants.LOADED_FILES: dagster.MetadataValue.json(
            loads.as_files([_FILE])
        )
    }
    instance = _instance([record])

    assert loads.loaded_files(instance, "metro_x", "2026-06-12") == {
        "b#5.csv": ("B#5.csv", 7, 1_700_000_000)
    }
    records_filter = instance.fetch_materializations.call_args.args[0]
    assert records_filter.asset_key == dagster.AssetKey(
        "metro_x_snowflake_table"
    )
    assert list(records_filter.asset_partitions) == ["2026-06-12"]


def test_archiving_a_loaded_file_changes_nothing() -> None:
    """The archive adds a suffix but keeps the size and mtime."""
    archived = deliveries.Delivery(
        "B#5.csv",
        pathlib.Path("/archive/B#5-20260615074009.csv"),
        _FILE.size,
        _FILE.mtime,
    )

    assert loads.fingerprint(loads.as_files([archived])) == (
        loads.fingerprint(loads.as_files([_FILE]))
    )
    assert not loads.changed(
        loads.as_files([archived]), loads.as_files([_FILE])
    )


def test_a_resend_under_the_same_name_is_a_change() -> None:
    """A new size or mtime is a new delivery, though the name is not."""
    resent = deliveries.Delivery(
        _FILE.file_name, _FILE.remote_path, 9, 1_700_000_060
    )

    assert loads.changed(loads.as_files([resent]), loads.as_files([_FILE]))
    assert loads.fingerprint(loads.as_files([resent])) != (
        loads.fingerprint(loads.as_files([_FILE]))
    )


def test_a_case_only_resend_changes_the_fingerprint() -> None:
    """`changed` sees a recased resend, so the run key must too."""
    recased = deliveries.Delivery(
        "B#5.CSV", _FILE.remote_path, _FILE.size, _FILE.mtime
    )

    assert loads.changed(loads.as_files([recased]), loads.as_files([_FILE]))
    assert loads.fingerprint(loads.as_files([recased])) != (
        loads.fingerprint(loads.as_files([_FILE]))
    )


def test_a_file_is_orphaned_only_when_nowhere_on_the_site() -> None:
    """A file still being written is present, so it keeps its rows."""
    loaded = loads.as_files([_FILE])

    assert not loads.orphaned(loaded, frozenset({"b#5.csv"}))
    assert loads.orphaned(loaded, frozenset()) == ["b#5.csv"]
