"""In this module are tests for how `_gxo_family` replaces a partition's
rows."""

import fnmatch
import pathlib
from typing import Final

import pytest

from sharkninja.common import asset_config
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _gxo_family
from tests.unit.third_party_logistics import _replacing

_PARTITION_KEY: Final = "2026-09-03"


def _delivered_name(config: asset_config.SFTPConfig) -> str:
    """A real-shaped delivery of the report for `_PARTITION_KEY`."""
    return config.pattern.replace("*", f"{_PARTITION_KEY}T080014995Z")


# Real names from `GXO_*`, several to a date.
_STORED_NAMES: Final = [
    f"GXO_CCC_Inventory_{stem}Z.csv"
    for stem in (
        "Activity_Prior_Day-en_2025-04-02T123456789",
        "Activity_Prior_Day-en_2025-04-02T161946094",
        "Activity_Prior_Day-en_2025-04-03T080649552",
        "Availability-en_2026-03-11T081524255",
        "Availability-en_2026-03-11T133907753",
        "Availability-en_2026-09-27T081535708",
    )
]


@pytest.mark.parametrize("config", _constants.GXO_CONFIGS[::3])
def test_the_scope_selects_what_the_validated_regex_did(
    config: asset_config.SFTPConfig,
) -> None:
    """Tests the prunable prefix selects exactly what the regex did."""
    names = [n for n in _STORED_NAMES if fnmatch.fnmatch(n, config.pattern)]
    by_regex = {
        n: _replacing.regex_date(n, r"-en_(\d{4}-\d{2}-\d{2})T") for n in names
    }

    for date in sorted({date for date in by_regex.values() if date}):
        assert _replacing.selected(
            _gxo_family.replacement(config), date.isoformat(), names
        ) == [name for name in names if by_regex[name] == date]


@pytest.mark.parametrize(
    "config",
    [*_constants.GXO_CONFIGS, *_constants.MEMGXO_CONFIGS],
    ids=lambda config: config.identifier,
)
def test_the_scope_prefix_agrees_with_the_delivery_pattern(
    config: asset_config.SFTPConfig,
) -> None:
    """Tests a partition's scope selects exactly the names the config's glob
    matches and `delivery_date` gives that date."""
    names = [
        *_STORED_NAMES,
        _delivered_name(config),
        config.pattern.replace("*", "2026-09-04T081535708Z"),
    ]
    delivered = [n for n in names if fnmatch.fnmatch(n, config.pattern)]
    dates = {_gxo_family.delivery_date(name) for name in delivered}
    assert None not in dates

    for date in dates:
        assert _replacing.selected(
            _gxo_family.replacement(config), str(date), names
        ) == [
            name
            for name in delivered
            if _gxo_family.delivery_date(name) == date
        ]


@pytest.mark.parametrize("check", _replacing.CHECKS)
@pytest.mark.parametrize(
    "config",
    [*_constants.GXO_CONFIGS, *_constants.MEMGXO_CONFIGS],
    ids=lambda config: config.identifier,
)
def test_a_load_replaces_only_its_dates_rows(
    config: asset_config.SFTPConfig,
    check: _replacing.Check,
    tmp_path: pathlib.Path,
) -> None:
    """Tests every report of both sites against each replacement check."""
    name = _delivered_name(config)
    check(
        _replacing.Report(
            assets=_gxo_family.build_report_assets(
                config,
                _gxo_family.build_partitions_def(
                    config.identifier.split("_", 1)[0]
                ),
            ),
            partition_key=_PARTITION_KEY,
            file_name_column="file_name",
            column=_constants.GXO_SOURCE_COLUMNS[config.identifier][0],
            delivered=name,
            stored=name,
            outside=[
                name.replace("2026-09-03", "2026-09-02"),
                name.replace("2026-09-03", "2026-09-04"),
                "legacy_backfill_2026-09-03",
            ],
        ),
        tmp_path,
    )
