"""In this module is the column handling the SFTP report families share."""

import re
from collections.abc import Sequence
from typing import Final

import dagster
from sharkninja.common import utils

COLUMNS_ARE_DECLARED_CHECK: Final = "columns_are_declared"

_NON_ALPHANUMERIC: Final = re.compile(r"[^0-9a-z]+")


def normalize_column_name(name: str) -> str:
    """A delivered header as the Snowflake table declares it.

    `snowflake.Client._assemble_copy_into` does not quote column names, so
    `Lot No.` has to become `lot_no` for the `COPY INTO` to be valid SQL.
    """
    return _NON_ALPHANUMERIC.sub("_", utils.to_snake_case(name)).strip("_")


def columns_are_declared_spec(asset_name: str) -> dagster.AssetCheckSpec:
    """The non-blocking column drift check on a report's gzipped asset."""
    return dagster.AssetCheckSpec(
        name=COLUMNS_ARE_DECLARED_CHECK,
        asset=asset_name,
        blocking=False,
        description="The report carries exactly the declared columns",
    )


def columns_are_declared(
    asset_name: str,
    declared: Sequence[str],
    delivered: Sequence[str],
) -> dagster.AssetCheckResult:
    """Whether a delivery carries exactly the declared columns.

    The load neither fails on an extra column (it is dropped) nor on a
    missing one (it loads NULL), so this check is what makes drift visible.
    """
    undeclared = [name for name in delivered if name not in declared]
    absent = [name for name in declared if name not in delivered]
    return dagster.AssetCheckResult(
        check_name=COLUMNS_ARE_DECLARED_CHECK,
        asset_key=dagster.AssetKey(asset_name),
        passed=not undeclared and not absent,
        severity=dagster.AssetCheckSeverity.WARN,
        metadata={
            "undeclared_in_table": undeclared,
            "absent_from_report": absent,
        },
    )
