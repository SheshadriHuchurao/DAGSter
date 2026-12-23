"""This module contains checks on the Barrett cycle count assets.

Separate from `barrett_cyclecount` itself because an asset check receives
the asset it checks as a parameter named after that asset, and that name
cannot be chosen: in the asset's own module the parameter would shadow the
asset function it is named for.
"""

import csv
import pathlib

import dagster
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import (
    barrett_cyclecount as barrett_cyclecount_assets,
)

_DATA_SET_NAME = barrett_cyclecount_assets.DATA_SET_DEF.data_set_name


@dagster.asset_check(
    asset=barrett_cyclecount_assets.barrett_cyclecount_csv,
    # Not blocking: a column the sheet gained or lost has to be visible, but
    # it must not stop the other 31 workbooks from loading. Every row that
    # does map still lands correctly, so there is nothing to hold back.
    blocking=False,
    description=(
        "Whether the workbooks carry exactly the columns the landing table "
        "declares"
    ),
)
def barrett_cyclecount_columns_are_declared(
    context: dagster.AssetCheckExecutionContext,
    barrett_cyclecount_csv: pathlib.Path,
) -> dagster.AssetCheckResult:
    """Whether this run's CSV carries exactly the declared columns.

    Column drift is the one breakage this feed absorbs silently, and neither
    half of it fails a run. `snowflake.Client._build_column_mapper` maps the
    CSV's header onto the table by name: a column the table does not declare
    is dropped, and a declared column the CSV lacks is loaded as NULL. Both
    are only logged, which is weak visibility for a column the 3PL added -
    its values are discarded on every run until somebody reads a run log.
    Restating it as a check puts it in the asset's own history instead, at
    `WARN` so the feed keeps flowing.

    A renamed column reads as both halves at once: the old name absent, the
    new name undeclared. Reordering is deliberately not reported, because
    the mapping is by name and so cannot shift a value.
    """
    expected = (
        _constants.BARRETT_CYCLECOUNT_SOURCE_COLUMNS
        + _constants.BARRETT_CYCLECOUNT_LOADER_COLUMNS
    )
    with barrett_cyclecount_csv.open(newline="", encoding="utf-8") as file:
        header = next(csv.reader(file), [])
    undeclared = [column for column in header if column not in expected]
    absent = [column for column in expected if column not in header]
    if undeclared:
        context.log.warning(
            f"{len(undeclared)} column(s) of the workbooks in "
            f"{barrett_cyclecount_assets.INITIAL_SFTP_DIRECTORY} are not "
            f"declared in {_DATA_SET_NAME} and are dropped on every run: "
            f"{undeclared}. Declaring them in "
            f"create_table_{_DATA_SET_NAME}.sql is what makes them land."
        )
    if absent:
        context.log.warning(
            f"{len(absent)} column(s) of {_DATA_SET_NAME} are absent from "
            f"the workbooks and load as NULL: {absent}. A column renamed at "
            "the source reads as one of these and one undeclared column "
            "together."
        )
    return dagster.AssetCheckResult(
        passed=not undeclared and not absent,
        severity=dagster.AssetCheckSeverity.WARN,
        metadata={
            "undeclared_in_the_table": undeclared,
            "absent_from_the_workbooks": absent,
            "columns_in_the_csv": len(header),
            "columns_declared": len(expected),
        },
    )
