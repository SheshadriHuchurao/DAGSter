"""In this module are tests for the Universal assets."""

import csv
import fnmatch
import gzip
import pathlib
from typing import Final
from unittest import mock

import pytest

import dagster
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _sftp_family
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)
from sharkninja.third_party_logistics.families.universal import (
    assets,
    deliveries,
)
from tests.unit.third_party_logistics import _replacing

_CONFIG: Final = universal_constants.CYCLECOUNT_CONFIG
_MORNING: Final = "SN Cycle counts 08.31.2026-08.31.2026-14-44.csv"
_EVENING: Final = "SN Cycle counts 08.31.2026-08.31.2026-18-30.csv"


def _date_files() -> list[assets.DateFile]:
    """Two files of 2026-08-31, as the gzipped asset hands them on."""
    return [
        assets.DateFile(
            deliveries.Delivery(name, 10, 1, pathlib.Path(f"/{name}")),
            pathlib.Path(f"/tmp/{index}.csv.gz"),
        )
        for index, name in enumerate((_MORNING, _EVENING))
    ]


def _context() -> mock.Mock:
    """An asset context for the 2026-08-31 partition."""
    return mock.Mock(partition_key="2026-08-31")


def test_the_download_shares_the_caftp_pool_and_retry() -> None:
    """Another 3PL may hold the shared account; a retry only re-downloads."""
    locals_ = [
        asset
        for asset in assets.UNIVERSAL_MIGRATED_ASSETS
        if asset.key.to_user_string().endswith("_local")
    ]

    assert locals_
    for asset in locals_:
        assert asset.op.retry_policy == _constants.CAFTP_RETRY_POLICY
        assert asset.op.pool == _constants.CAFTP_SFTP_POOL


def test_each_file_of_a_date_is_its_own_upload() -> None:
    """Two files of one date go to two objects, from their own gzip."""
    date_files = _date_files()

    uploaded = assets.uploads(
        assets.data_set_def(_CONFIG), _context(), date_files
    )

    assert [local for _, local in uploaded] == [f.path for f in date_files]
    assert len({str(object_def.path) for object_def, _ in uploaded}) == 2


def _written(
    config: universal_constants.UniversalReportConfig,
    directory: pathlib.Path,
    delivered: dict[str, list[str]],
) -> list[assets.DateFile]:
    """A date's files as the gzipped asset hands them on, each holding its
    first-column values."""
    directory.mkdir(parents=True)
    date_files = []
    for index, (name, values) in enumerate(delivered.items()):
        gzipped = directory / f"{index}.csv.gz"
        with gzip.open(gzipped, "wt", newline="") as csv_file:
            csv.writer(csv_file).writerows(
                [[config.columns[0]], *([value] for value in values)]
            )
        date_files.append(
            assets.DateFile(
                deliveries.Delivery(name, 1, 1, pathlib.Path(f"/{name}")),
                gzipped,
            )
        )
    return date_files


def _load(
    config: universal_constants.UniversalReportConfig,
    table: _replacing.Table,
    tmp_path: pathlib.Path,
    delivered: dict[str, list[str]],
) -> dict[str, object]:
    """One run of 2026-09-09 delivering `delivered` against the stand-in
    table; its metadata."""
    run_dir = tmp_path / f"run-{len(list(tmp_path.iterdir()))}"
    date_files = _written(config, run_dir, delivered)
    context = mock.Mock(partition_key="2026-09-09")
    data_set = assets.data_set_def(config)
    for object_def, local in assets.uploads(data_set, context, date_files):
        table.objects[f"x/{object_def.path_relative_to_data_set}"] = local
    client = mock.Mock()
    client.execute_domain_script.side_effect = table.execute
    connection = mock.Mock()
    connection.rollback.side_effect = table.rollback
    result = assets.load(
        config,
        data_set,
        _sftp_family.TableLoad(context, client, connection, None, date_files),
    )
    return dict(result.metadata or {})


def _rows(
    table: _replacing.Table, config: universal_constants.UniversalReportConfig
) -> list[tuple[object, object]]:
    """Each row's file and first value, sorted."""
    return sorted(
        (row["_file_name"], row[config.columns[0]]) for row in table.rows
    )


_INVENTORY: Final = universal_constants.INVENTORY_CONFIG
_OTHER_DATES: Final = {
    _INVENTORY.identifier: [
        "EPAutoReport_20260908030005.csv",
        "EPAutoReport_20260910030006.csv",
    ],
    _CONFIG.identifier: [
        "SN Cycle counts 09.08.2026-09.08.2026-05-57.csv",
        "SN Cycle counts 09.10.2026-09.10.2026-14-44.csv",
    ],
}


def _holding(
    config: universal_constants.UniversalReportConfig,
) -> list[_replacing.Row]:
    """A table holding one row of each other date's file."""
    return [
        {"_file_name": name, config.columns[0]: "other"}
        for name in _OTHER_DATES[config.identifier]
    ]


@pytest.mark.parametrize(
    ("config", "name"),
    [
        (_INVENTORY, "EPAutoReport_20260909030006.csv"),
        (_CONFIG, "SN Cycle counts 09.09.2026-09.09.2026-15-18.csv"),
    ],
    ids=["inventory", "cyclecount"],
)
def test_a_rerun_or_resend_replaces_and_other_dates_stay(
    config: universal_constants.UniversalReportConfig,
    name: str,
    tmp_path: pathlib.Path,
) -> None:
    """Tests a re-run keeps the count, a changed resend replaces its rows,
    an empty file clears them and no other date's rows are touched."""
    table = _replacing.Table(_holding(config))
    others = [(n, "other") for n in _OTHER_DATES[config.identifier]]

    _load(config, table, tmp_path, {name: ["1", "2"]})
    metadata = _load(config, table, tmp_path, {name: ["1", "2"]})
    assert _rows(table, config) == sorted([*others, (name, "1"), (name, "2")])
    assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (2, 2)

    _load(config, table, tmp_path, {name: ["3"]})
    assert _rows(table, config) == sorted([*others, (name, "3")])

    _load(config, table, tmp_path, {name: []})
    assert _rows(table, config) == sorted(others)


def test_a_cyclecount_date_keeps_a_batch_it_does_not_reload(
    tmp_path: pathlib.Path,
) -> None:
    """Tests two batches of 2026-09-09 both load, and a later run of one
    leaves the other's rows alone."""
    morning = "SN Cycle counts 09.09.2026-09.09.2026-06-04.csv"
    evening = "SN Cycle counts 09.09.2026-09.09.2026-15-18.csv"
    table = _replacing.Table([])

    metadata = _load(
        _CONFIG, table, tmp_path, {morning: ["a", "b"], evening: ["c"]}
    )
    _load(_CONFIG, table, tmp_path, {evening: ["d"]})

    assert metadata["source_files"] == dagster.MetadataValue.json(
        [morning, evening]
    )
    assert metadata["rows_loaded"] == 3
    assert metadata[universal_constants.FILES_DIGEST] == (
        deliveries.files_digest(
            [
                deliveries.Delivery(name, 1, 1, pathlib.Path(f"/{name}"))
                for name in (morning, evening)
            ]
        )
    )

    assert _rows(table, _CONFIG) == [
        (morning, "a"),
        (morning, "b"),
        (evening, "d"),
    ]


def test_an_inventory_resend_under_a_new_name_replaces_the_date(
    tmp_path: pathlib.Path,
) -> None:
    """Tests inventory, one delivery a day, replaces its whole date."""
    table = _replacing.Table([])

    _load(
        _INVENTORY, table, tmp_path, {"EPAutoReport_20260909030006.csv": ["a"]}
    )
    _load(
        _INVENTORY, table, tmp_path, {"EPAutoReport_20260909091500.csv": ["b"]}
    )

    assert _rows(table, _INVENTORY) == [
        ("EPAutoReport_20260909091500.csv", "b")
    ]


def test_a_failed_copy_rolls_back(tmp_path: pathlib.Path) -> None:
    """Tests the delete does not stand without its copies."""
    name = "SN Cycle counts 09.09.2026-09.09.2026-15-18.csv"
    table = _replacing.Table([])
    _load(_CONFIG, table, tmp_path, {name: ["a"]})
    before = list(table.rows)
    table.fail = True

    with pytest.raises(RuntimeError, match="COPY failed"):
        _load(_CONFIG, table, tmp_path, {name: ["b"]})

    assert table.rows == before


# Real inventory names from `UNIVERSAL_INVENTORY` and its `_migrated` table.
_INVENTORY_NAMES: Final = (
    "EPAutoReport_20260909030006.csv",
    "EPAutoReport_20260928030005.csv",
    "EPAutoReport_20260930030006.csv",
    "EPAutoReport_20161103030004.csv",
)


def test_the_inventory_scope_selects_what_the_validated_regex_did() -> None:
    """Tests the prunable prefix selects exactly what the regex did."""
    by_regex = {
        name: _replacing.regex_date(
            name, r"^EPAutoReport_(\d{8})\d{6}", "%Y%m%d"
        )
        for name in _INVENTORY_NAMES
    }

    for date in sorted({date for date in by_regex.values() if date}):
        assert _replacing.selected(
            assets.replacement(_INVENTORY),
            date.isoformat(),
            _INVENTORY_NAMES,
        ) == [name for name in _INVENTORY_NAMES if by_regex[name] == date]


@pytest.mark.parametrize(
    "config",
    [
        config
        for config in universal_constants.CONFIGS
        if config.identifier in universal_constants.LATEST_DELIVERY_ONLY
    ],
    ids=lambda config: config.identifier,
)
def test_the_scope_prefix_agrees_with_the_delivery_pattern(
    config: universal_constants.UniversalReportConfig,
) -> None:
    """Tests a partition's scope selects exactly the names the config's own
    glob and date pattern give that date."""
    names = [
        name for name in _INVENTORY_NAMES if fnmatch.fnmatch(name, config.glob)
    ]
    dates = {config.delivery_date(name) for name in names}
    assert names and None not in dates

    for date in dates:
        assert date
        assert _replacing.selected(
            assets.replacement(config), date.isoformat(), names
        ) == [name for name in names if config.delivery_date(name) == date]
