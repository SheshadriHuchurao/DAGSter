"""In this module are tests for the Motivational assets."""

import datetime
import fnmatch
import pathlib
from typing import Final

import pytest

import dagster
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    assets,
    deliveries,
    partitions,
)
from tests.unit.third_party_logistics import _replacing


def test_the_download_retries_a_refused_caftp_session() -> None:
    """Another 3PL may hold the shared account; a retry only re-downloads."""
    locals_ = [
        asset
        for asset in assets.MOTIVATIONAL_MIGRATED_ASSETS
        if asset.key.to_user_string().endswith("_local")
    ]

    assert locals_
    for asset in locals_:
        assert asset.op.retry_policy == _constants.CAFTP_RETRY_POLICY


def _key(merchant_id: str) -> dagster.MultiPartitionKey:
    """The 2026-09-25 partition of one merchant."""
    return partitions.partition_key(datetime.date(2026, 9, 25), merchant_id)


# Real names from `MOTIVATIONAL_*` and `MOTIVATIONAL_*_MIGRATED`, inbox and
# archived, and the validated scope's date and merchant regexes.
_CASES: Final = (
    (
        motivational_constants.CYCLECOUNT_CONFIG,
        (
            "735_cycle_counts_20260925-20260928073004.csv",
            "735_cycle_counts_20260925.csv",
            "735_cycle_counts_20260929.csv",
            "2502_cycle_counts_20260925-20260928073005.csv",
            "2502_cycle_counts_20260929.csv",
            "142_cycle_counts_20260909_1109.csv",
        ),
        (r"^\d+_cycle_counts_(\d{8})", r"^(\d+)_"),
    ),
    (
        motivational_constants.INVENTORY_CONFIG,
        (
            "142-ClientInventory-20250910.csv",
            "142-ClientInventory-20260928.csv",
            "2502-ClientInventory-20260928.csv",
            "2502-ClientInventory-20260929.csv",
        ),
        (r"^\d+-ClientInventory-(\d{8})", r"^(\d+)-"),
    ),
)


@pytest.mark.parametrize(
    ("config", "names", "validated"), _CASES, ids=["cyclecount", "inventory"]
)
def test_the_scope_selects_what_the_validated_regex_did(
    config: motivational_constants.MotivationalReportConfig,
    names: tuple[str, ...],
    validated: tuple[str, str],
) -> None:
    """Tests the prunable prefix selects exactly the names the regexes did,
    for every merchant and date they read."""
    date_pattern, merchant_pattern = validated
    by_regex = {
        name: (
            _replacing.regex_date(name, date_pattern, "%Y%m%d"),
            _replacing.regex_part(name, merchant_pattern),
        )
        for name in names
    }

    for date, merchant_id in set(by_regex.values()):
        assert date and merchant_id
        for merchant in (merchant_id, "7", "73", "7350"):
            assert _replacing.selected(
                assets.replacement(config),
                partitions.partition_key(date, merchant),
                names,
            ) == [name for name in names if by_regex[name] == (date, merchant)]


@pytest.mark.parametrize(
    ("config", "names"),
    [(config, names) for config, names, _ in _CASES],
    ids=["cyclecount", "inventory"],
)
def test_the_scope_prefix_agrees_with_the_delivery_pattern(
    config: motivational_constants.MotivationalReportConfig,
    names: tuple[str, ...],
) -> None:
    """Tests a partition's scope selects exactly the delivered names the
    config's own glob and date pattern give that date and merchant."""
    for merchant_id in config.merchants.accepted:
        delivered = [
            deliveries.delivered_name(name)
            for name in names
            if fnmatch.fnmatch(name, config.glob(merchant_id))
        ]
        assert delivered
        for date in {
            deliveries.delivery_date(name, config.date_pattern)
            for name in delivered
        }:
            assert date
            assert _replacing.selected(
                assets.replacement(config),
                partitions.partition_key(date, merchant_id),
                names,
            ) == [
                name
                for name in names
                if fnmatch.fnmatch(name, config.glob(merchant_id))
                and deliveries.delivery_date(name, config.date_pattern) == date
            ]


# Each report's partition 2026-09-25 of one merchant, the cycle count one
# delivered from the archive and stored under its delivered name.
_REPORTS: Final = (
    _replacing.Report(
        assets=assets.build_report_assets(
            motivational_constants.CYCLECOUNT_CONFIG
        ),
        partition_key=_key("735"),
        file_name_column="_file_name",
        column=motivational_constants.CYCLECOUNT_CONFIG.columns[0],
        delivered="735_cycle_counts_20260925-20260928073004.csv",
        stored="735_cycle_counts_20260925.csv",
        outside=(
            "2502_cycle_counts_20260925.csv",
            "735_cycle_counts_20260924-20260927073004.csv",
            "735_cycle_counts_20260926.csv",
        ),
    ),
    _replacing.Report(
        assets=assets.build_report_assets(
            motivational_constants.INVENTORY_CONFIG
        ),
        partition_key=_key("2502"),
        file_name_column="_file_name",
        column=motivational_constants.INVENTORY_CONFIG.columns[0],
        delivered="2502-ClientInventory-20260925.csv",
        stored="2502-ClientInventory-20260925.csv",
        outside=(
            "142-ClientInventory-20260925.csv",
            "2502-ClientInventory-20260924.csv",
            "2502-ClientInventory-20260926.csv",
        ),
    ),
)


@pytest.mark.parametrize("check", _replacing.CHECKS)
@pytest.mark.parametrize("report", _REPORTS, ids=["cyclecount", "inventory"])
def test_a_load_replaces_only_its_merchants_date(
    report: _replacing.Report,
    check: _replacing.Check,
    tmp_path: pathlib.Path,
) -> None:
    """Tests both reports against each replacement check."""
    check(report, tmp_path)
