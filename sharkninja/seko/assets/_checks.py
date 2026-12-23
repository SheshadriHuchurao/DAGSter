"""Checks that report what a green run cannot say on its own.

Every check is non-blocking. A carrier billing a charge type nobody has
seen before is routine rather than a defect, and refusing the invoice
would keep real freight spend out of Snowflake while somebody worked
out what changed. So the rows land, the check turns red, and the run
log says exactly which column to add.

The checks live here rather than beside the assets because a check
takes the asset it checks as a parameter, and the two names would
collide in one module.
"""

import datetime
import pathlib
import re
from typing import Any, Final, NamedTuple, Optional, Union

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.seko import _constants
from sharkninja.seko.assets import _common, _parsing

# Columns the COPY populates itself, which the parsed CSV never carries.
_SYSTEM_COLUMNS: Final = frozenset({"_loaded_at", "_file_name"})

# Snowflake hands a result row back as either a mapping or a tuple,
# depending on the cursor in use.
_Row = Union[dict[Any, Any], tuple[Any, ...]]


class _Target(NamedTuple):
    """What a Snowflake-backed check needs to reach its table."""

    region: _constants.Region
    s3_resource: s3.S3Resource
    snowflake: dagster_snowflake.SnowflakeResource


_COLUMN_DEFINITION: Final = re.compile(
    r"^\s{4}([a-z_][a-z0-9_]*)\s", re.MULTILINE
)


def build_invoice_checks(
    region: _constants.Region,
) -> list[dagster.AssetChecksDefinition]:
    """Every check covering one region's invoices.

    Args:
        region: The carrier's configuration.

    Returns:
        The checks, for `Definitions(asset_checks=...)`.
    """
    stem = f"seko_{region.name}_shipment_invoice"
    gzipped_key = dagster.AssetKey(f"{stem}_gzipped")
    table_key = dagster.AssetKey(f"{stem}_snowflake_table")

    @dagster.asset_check(
        asset=gzipped_key,
        name="charges_reconcile",
        blocking=False,
        description=(
            "Warns when a row's charge columns do not sum to its "
            f"{region.sum_target_column.lower()}, which is what a charge "
            "the table cannot hold looks like."
        ),
    )
    def charges_reconcile(
        context: dagster.AssetCheckExecutionContext,
    ) -> dagster.AssetCheckResult:
        frame = _parsed_rows(context)
        target = _parsing.normalise_column(region.sum_target_column)
        charges = reconciled_charge_columns(frame, region)
        result = _reconcile(frame, charges, target)
        return dagster.AssetCheckResult(
            passed=not (
                result.differences
                or result.without_target
                or result.target_missing
            ),
            severity=dagster.AssetCheckSeverity.WARN,
            description=(
                f"{target!r} is not on this invoice, so no row's "
                "charges can be reconciled against it."
                if result.target_missing
                else f"{len(result.differences)} of {len(frame)} row(s) "
                f"differ from {target} by more than "
                f"${_constants.CHARGE_SUM_TOLERANCE:.2f}; "
                f"{result.without_target} carry no {target} to compare "
                "against."
            ),
            metadata={
                "rows": len(frame),
                "rows_not_reconciling": len(result.differences),
                "rows_without_target": result.without_target,
                "target_column_missing": result.target_missing,
                "charge_columns": len(charges),
                "worst_difference": max(result.differences, default=0.0),
            },
        )

    @dagster.asset_check(
        asset=gzipped_key,
        name="total_charge_present",
        blocking=False,
        description=(
            "Fails when a shipment row carries no total charge, the "
            "figure logistics and finance read this table for."
        ),
    )
    def total_charge_present(
        context: dagster.AssetCheckExecutionContext,
    ) -> dagster.AssetCheckResult:
        frame = _parsed_rows(context)
        column = _parsing.normalise_column(region.total_column)
        absent = column not in frame
        missing = 0 if absent else int(frame[column].isna().sum())
        # An empty frame has no row missing a total, so without the row
        # count this check passes an invoice that yielded nothing at all.
        return dagster.AssetCheckResult(
            passed=not absent and missing == 0 and len(frame) > 0,
            severity=dagster.AssetCheckSeverity.ERROR,
            description=(
                f"{column!r} is not on this invoice at all, so no row "
                "carries a total."
                if absent
                else (
                    f"{missing} of {len(frame)} row(s) have no " f"{column}."
                    if len(frame)
                    else "The invoice produced no shipment rows."
                )
            ),
            metadata={"rows": len(frame), "rows_without_total": missing},
        )

    @dagster.asset_check(
        asset=gzipped_key,
        name="columns_are_declared",
        blocking=False,
        description=(
            "Warns when the invoice carries a column the table does not "
            "declare, which the loader would otherwise drop with only a "
            "line in the run log."
        ),
    )
    def columns_are_declared(
        context: dagster.AssetCheckExecutionContext,
    ) -> dagster.AssetCheckResult:
        frame = _parsed_rows(context)
        declared = _declared_columns(region)
        undeclared = sorted(set(frame.columns) - declared)
        # Both provenance columns are injected by the COPY itself, so
        # neither can ever be in the parsed CSV.
        absent = sorted(declared - set(frame.columns) - _SYSTEM_COLUMNS)
        return dagster.AssetCheckResult(
            passed=not undeclared,
            severity=dagster.AssetCheckSeverity.WARN,
            description=(
                f"{len(undeclared)} column(s) on the invoice are not "
                f"declared in {region.table_name}: {undeclared}."
            ),
            metadata={
                "undeclared_columns": undeclared,
                "declared_but_absent": absent,
            },
        )

    @dagster.asset_check(
        asset=table_key,
        name="invoices_are_arriving",
        blocking=False,
        description=(
            f"Fails when the gap since the previous {region.carrier} "
            f"load is more than {region.max_days_stale} days. Invoices "
            f"arrive {region.cadence}, so a load that follows a longer "
            "silence than that is reporting a break in the rhythm."
        ),
    )
    def invoices_are_arriving(
        context: dagster.AssetCheckExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.AssetCheckResult:
        rows = _query(
            context,
            _Target(region, s3_resource, snowflake),
            "days_since_last_load",
            {
                "table_name": region.table_name.upper(),
                "run_started_at": _run_started_at(context).isoformat(),
            },
        )
        stale = _first_value(rows)
        # NULL means no load precedes this one, so there is no rhythm yet
        # to have broken. That is the first invoice a deployment loads,
        # and reporting a break on it would put a red check on every new
        # environment's first run.
        days = int(stale) if stale is not None else None
        return dagster.AssetCheckResult(
            passed=days is None or days <= region.max_days_stale,
            severity=dagster.AssetCheckSeverity.ERROR,
            description=(
                f"{days} day(s) since the previous load; invoices "
                f"arrive {region.cadence}."
                if days is not None
                else "First load of this table; nothing to measure against."
            ),
            metadata={
                "days_since_last_load": days if days is not None else -1,
                "threshold_days": region.max_days_stale,
            },
        )

    @dagster.asset_check(
        asset=table_key,
        name="no_repeated_file_rows",
        blocking=False,
        description=(
            "Warns when one invoice file's rows appear more than once, "
            "which is what re-materialising an already-loaded invoice "
            "does to an append-only table."
        ),
    )
    def no_repeated_file_rows(
        context: dagster.AssetCheckExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.AssetCheckResult:
        rows = _query(
            context,
            _Target(region, s3_resource, snowflake),
            "duplicate_invoice_rows",
            {
                "table_name": region.table_name,
                "file_name": _common.file_name_for(
                    _common.required_tag(context, _common.INVOICE_TAG)
                ),
                "key_column": _parsing.normalise_column(region.key_column),
            },
        )
        events, total = _two_values(rows)
        without_key = _nth_value(rows, 2)
        return dagster.AssetCheckResult(
            # A row with no tracking number cannot be tied to a
            # shipment, so it can be neither reconciled nor matched
            # downstream. The query has always counted them; passing
            # while the count was above nought reported success for
            # rows that identify nothing.
            passed=events <= 1 and not without_key,
            severity=dagster.AssetCheckSeverity.WARN,
            description=(
                f"This invoice was copied {events} time(s), landing "
                f"{total} row(s); {without_key} carry no tracking "
                "number."
            ),
            metadata={
                "load_events": events,
                "total_rows": total,
                "rows_without_key": without_key,
            },
        )

    @dagster.asset_check(
        asset=table_key,
        name="table_matches_declaration",
        blocking=False,
        description=(
            "Fails when the table Snowflake holds differs from the "
            "columns the CREATE TABLE script declares, which the COPY "
            "and the reconciliation check would otherwise disagree "
            "about in silence."
        ),
    )
    def table_matches_declaration(
        context: dagster.AssetCheckExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.AssetCheckResult:
        rows = _query(
            context,
            _Target(region, s3_resource, snowflake),
            "table_columns",
            {"table_name": region.table_name},
        )
        live = {str(_first_of(row)).lower() for row in rows}
        declared = _declared_columns(region)
        missing = sorted(declared - live)
        extra = sorted(live - declared)
        return dagster.AssetCheckResult(
            passed=not missing and not extra,
            severity=dagster.AssetCheckSeverity.ERROR,
            description=(
                f"{len(missing)} declared column(s) are not on the "
                f"table and {len(extra)} table column(s) are not "
                "declared. A declared column the table lacks is the "
                "dangerous one: the invoice carries it, the checks "
                "count it, and the COPY drops it."
                if missing or extra
                else "The table matches its declaration."
            ),
            metadata={
                "declared_but_not_on_table": str(missing),
                "on_table_but_not_declared": str(extra),
            },
        )

    return [
        charges_reconcile,
        total_charge_present,
        columns_are_declared,
        invoices_are_arriving,
        no_repeated_file_rows,
        table_matches_declaration,
    ]


def reconciled_charge_columns(
    frame: pd.DataFrame, region: _constants.Region
) -> list[str]:
    """The charge columns a row's total is checked against.

    Only those the table declares. Summing the frame's own charge
    columns would include a charge type the carrier has just
    introduced: the row would reconcile exactly and the check would
    pass, while the loader dropped that column and its money on the way
    into Snowflake, which is the one thing this check exists to catch.
    """
    declared = _declared_columns(region)
    return [
        column
        for column in _parsing.charge_columns(frame, region.non_charge_columns)
        if column in declared
    ]


def declared_column_order(table_name: str) -> list[str]:
    """The table's columns in declared order, read from its `CREATE TABLE` script."""
    return _COLUMN_DEFINITION.findall(
        definition_path(table_name).read_text(encoding="utf-8")
    )


def definition_path(table_name: str) -> pathlib.Path:
    """The `CREATE TABLE` script that defines a table."""
    return (
        pathlib.Path(__file__).parent.parent
        / "sql"
        / f"create_table_{table_name}.sql"
    )


def _parsed_rows(
    context: dagster.AssetCheckExecutionContext,
) -> pd.DataFrame:
    """The rows this run just wrote, read back from its gzipped CSV.

    Read from the file rather than passed in, so each check stands on
    its own and the asset does not have to carry a frame through the
    chain. The file is a few kilobytes.
    """
    path = _common.gzipped_path_for(context.run)
    return pd.read_csv(path, dtype=str, keep_default_na=True)


class _Reconciliation(NamedTuple):
    """What comparing each row's charges against its total found.

    Attributes:
        differences: How far each row that does not reconcile is from
            its expected total.
        without_target: Rows whose expected total is missing or
            unreadable. Nothing can be compared against them, so they
            are reported rather than passed over: a Canadian row with no
            subtotal would otherwise reconcile by never being looked at.
        target_missing: Whether the column holding the expected total is
            absent from the invoice altogether, which makes the check
            impossible rather than merely empty.
    """

    differences: list[float]
    without_target: int
    target_missing: bool


def _reconcile(
    frame: pd.DataFrame, charges: list[str], target: str
) -> _Reconciliation:
    """How far each row's charges are from its expected total."""
    if target not in frame.columns:
        return _Reconciliation([], 0, True)
    differences = []
    without_target = 0
    for _, row in frame.iterrows():
        expected = _parsing.to_number(row.get(target))
        if expected is None:
            without_target += 1
            continue
        total = sum(
            _parsing.to_number(row.get(name)) or 0.0 for name in charges
        )
        difference = abs(total - expected)
        if difference > _constants.CHARGE_SUM_TOLERANCE:
            differences.append(round(difference, 2))
    return _Reconciliation(differences, without_target, False)


def _first_of(row: _Row) -> Any:
    """The first value of a result row, however Snowflake shaped it."""
    if isinstance(row, dict):
        return next(iter(row.values()), None)
    return row[0] if row else None


def _declared_columns(region: _constants.Region) -> set[str]:
    """Every column the region's table declares."""
    return set(declared_column_order(region.table_name))


def _run_started_at(
    context: dagster.AssetCheckExecutionContext,
) -> datetime.datetime:
    """When the run this check belongs to began.

    Separates a load this run made from one it found already there. The
    pre-load guard skips an invoice the table already holds, so "the
    newest load" is this run's on one path and someone else's on the
    other; only the run's own clock tells them apart.

    Falling back to the current time would place the bound after every
    load, including this run's, so the gap would always measure as
    nought and the check could never report a silence. An unavailable
    start time is therefore loud rather than silently green.
    """
    record = context.instance.get_run_record_by_id(context.run.run_id)
    started = record.start_time if record else None
    if started is None:
        raise dagster.Failure(
            "This run has no recorded start time, so a load it made "
            "cannot be told from one that was already there and the "
            "gap since the previous load cannot be measured."
        )
    return datetime.datetime.fromtimestamp(started, tz=datetime.timezone.utc)


def _query(
    context: dagster.AssetCheckExecutionContext,
    target: _Target,
    script: str,
    field_mapping: dict[str, str],
) -> list[_Row]:
    """One of the domain's SQL scripts, run against Snowflake."""
    with target.snowflake.get_connection() as connection:
        client = sn_snowflake.Client(
            context.log,
            target.s3_resource,
            target.region.data_set_def,
            connection,
        )
        # A check opens its own connection, which starts with no schema
        # selected, so an unqualified table name would not resolve. The
        # schema always exists by the time a check runs; this selects it.
        client.create_and_set_schema()
        return list(client.execute_domain_script(script, field_mapping))


def _row_values(row: _Row) -> list[Any]:
    """One result row's values, however the driver shaped it."""
    if isinstance(row, dict):
        return list(row.values())
    return list(row)


def _first_value(rows: list[_Row]) -> Optional[Any]:
    """The first column of the first row, if there is one."""
    for row in rows:
        values = _row_values(row)
        if values and values[0] is not None:
            return values[0]
    return None


def _nth_value(rows: list[_Row], index: int) -> int:
    """One column of the first row, as a count."""
    for row in rows:
        values = _row_values(row)
        if len(values) > index:
            return int(values[index] or 0)
    return 0


def _two_values(rows: list[_Row]) -> tuple[int, int]:
    """The first two columns of the first row, as counts."""
    for row in rows:
        values = _row_values(row)
        if len(values) >= 2:
            return int(values[0] or 0), int(values[1] or 0)
    return 0, 0
