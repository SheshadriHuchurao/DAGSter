"""Tests that the US table declares the charge headers SEKO bills under."""

import logging
from typing import Final

import pandas as pd
import pytest

from sharkninja.seko import _constants
from sharkninja.seko.assets import _checks, _common, _parsing

_LOGGER = logging.getLogger(__name__)

# Carrier headers and their target columns, pinned because normalising
# drops the `+` of `BeyondTier5+` and prefixes `2Man` with `_`.
_NEW_HEADERS: Final = {
    "2Man": "_2man",
    "BeyondTier1": "beyondtier1",
    "BeyondTier2": "beyondtier2",
    "BeyondTier3": "beyondtier3",
    "BeyondTier4": "beyondtier4",
    "BeyondTier5+": "beyondtier5",
    "BeyondTier6": "beyondtier6",
    "BeyondTier7": "beyondtier7",
    "BeyondTier8": "beyondtier8",
    "Attempt": "attempt",
    "Repackaging": "repackaging",
    "Special": "special",
    "FieldDestroy": "fielddestroy",
}


@pytest.mark.parametrize(("header", "column"), _NEW_HEADERS.items())
def test_each_new_header_normalises_to_its_declared_column(
    header: str, column: str
) -> None:
    """The normaliser renders each header as the declared column name."""
    assert _parsing.normalise_column(header) == column
    declared = _common.numeric_columns(_constants.UNITED_STATES.table_name)
    assert column in declared


def test_the_audit_columns_stay_last() -> None:
    """The audit columns stay last."""
    order = _checks.declared_column_order(_constants.UNITED_STATES.table_name)
    assert order[-2:] == ["_loaded_at", "_file_name"]


def test_the_new_charges_are_reconciled_against_the_total() -> None:
    """Reconciliation counts the new charges."""
    headers = ["Seko Reference", "Freight", *_NEW_HEADERS, "Total Charge"]
    frame = _parsing.prepare_headers(
        pd.DataFrame([["S1", *range(len(headers) - 1)]], columns=headers),
        _constants.UNITED_STATES.max_unlabelled_charges,
        _LOGGER,
    )
    counted = _checks.reconciled_charge_columns(
        frame, _constants.UNITED_STATES
    )
    assert set(_NEW_HEADERS.values()) <= set(counted)
