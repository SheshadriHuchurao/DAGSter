"""In this module is a stand-in table for the loads that replace a
partition's rows, and the checks every such family must pass.

`Table` runs the fields `_sftp_family.replace_fields` renders the way
`replace_partition_rows.sql` would: it deletes the rows the scope's SQL
matches, then copies the object's CSV, and a rollback undoes both.
"""

import csv
import dataclasses
import datetime
import gzip
import pathlib
import re
from collections.abc import Callable, Sequence
from typing import Any, Final, Union
from unittest import mock

import pytest

import dagster
from sharkninja.third_party_logistics.assets import _sftp_family

_CLIENT: Final = (
    "sharkninja.third_party_logistics.assets._sftp_family.sn_snowflake.Client"
)

_STARTS_WITH: Final = re.compile(r"^STARTSWITH\((\w+), '((?:[^']|'')*)'\)$")
_IN: Final = re.compile(r"^(\w+) IN \((.*)\)$")
_LITERAL: Final = re.compile(r"'((?:[^']|'')*)'")

Row = dict[str, Union[str, None]]


def _unquoted(literal: str) -> str:
    """A Snowflake literal's value, as `_sftp_family.sql_literals` quotes it."""
    return literal.replace("''", "'").replace("\\\\", "\\")


def in_scope(scope: str, row: Row) -> bool:
    """Whether a row meets every condition of a rendered scope."""
    for condition in scope.split(" AND "):
        if starts_with := _STARTS_WITH.match(condition):
            met = (row[starts_with[1]] or "").startswith(
                _unquoted(starts_with[2])
            )
        elif in_names := _IN.match(condition):
            met = row[in_names[1]] in [
                _unquoted(name) for name in _LITERAL.findall(in_names[2])
            ]
        else:
            raise AssertionError(f"Unrendered condition: {condition}")
        if not met:
            return False
    return True


def regex_part(file_name: str, pattern: str) -> Union[str, None]:
    """The first group `pattern` finds, as the validated scope's
    `REGEXP_SUBSTR(..., 1, 1, 'e')` read it."""
    match = re.search(pattern, file_name)
    return match.group(1) if match else None


def regex_date(
    file_name: str, pattern: str, date_format: str = "%Y-%m-%d"
) -> Union[datetime.date, None]:
    """The date the validated scope's `TRY_TO_DATE(REGEXP_SUBSTR(...))`
    read from a name, NULL where it read none."""
    part = regex_part(file_name, pattern)
    try:
        return datetime.datetime.strptime(part or "", date_format).date()
    except ValueError:
        return None


def selected(
    replacement: _sftp_family.Replacement,
    partition_key: Union[str, dagster.MultiPartitionKey],
    file_names: Sequence[str],
) -> list[str]:
    """The names a partition's rendered scope selects."""
    with dagster.build_asset_context(partition_key=partition_key) as context:
        scope = _sftp_family.scope_sql(replacement, context, [])
    return [
        name
        for name in file_names
        if in_scope(scope, {replacement.file_name_column: name})
    ]


@dataclasses.dataclass
class Table:
    """A `_migrated` table's rows, and the objects its stage holds."""

    rows: list[Row]
    objects: dict[str, pathlib.Path] = dataclasses.field(default_factory=dict)
    fail: bool = False
    _before: list[Row] = dataclasses.field(default_factory=list)

    def execute(
        self, script: str, fields: Union[dict[str, str], None] = None
    ) -> list[tuple[Any, ...]]:
        """Runs one of the replace's scripts over these rows, answering with
        each statement's result as Snowflake does."""
        done = ("Statement executed successfully.",)
        if script == _sftp_family.CURRENT_SCHEMA_SCRIPT:
            return [("TEST_DATABASE", "THIRD_PARTY_LOGISTICS")]
        if script == _sftp_family.COMMIT_SCRIPT:
            return [done]
        assert fields
        if script == _sftp_family.DELETE_SCRIPT:
            self._before = list(self.rows)
            self.rows = [
                row for row in self.rows if not in_scope(fields["scope"], row)
            ]
            return [done, (len(self._before) - len(self.rows),)]
        assert script == _sftp_family.COPY_SCRIPT
        if self.fail:
            raise RuntimeError("COPY failed")
        object_name = _unquoted(fields["object_name"][1:-1])
        with gzip.open(
            next(
                path
                for key, path in self.objects.items()
                if key.endswith(f"/{object_name}")
            ),
            "rt",
            newline="",
        ) as csv_file:
            records = list(csv.reader(csv_file))[1:]
        columns = fields["columns"].split(", ")
        expressions = fields["expressions"].split(", ")
        for record in records:
            self.rows.append(
                {
                    column: _evaluate(expression, record)
                    for column, expression in zip(columns, expressions)
                }
            )
        return [(object_name, "LOADED", len(records), len(records), 1, 0)]

    def rollback(self) -> None:
        """Undoes the open transaction."""
        self.rows = self._before

    def names(self, column: str) -> list[Union[str, None]]:
        """Each row's stored file name, in order."""
        return [row[column] for row in self.rows]


def _evaluate(expression: str, record: list[str]) -> Union[str, None]:
    """One `COPY` select expression's value for a CSV record."""
    if expression.startswith("$"):
        return record[int(expression[1:]) - 1] or None
    if expression == "NULL":
        return None
    if literal := _LITERAL.fullmatch(expression):
        return _unquoted(literal.group(1))
    return "loaded-at"


@dataclasses.dataclass(frozen=True)
class Report:
    """One family report, as the checks need it.

    Attributes:
        assets: The report's four assets, as its family builds them.
        partition_key: The partition the checks load.
        file_name_column: The column the delivered name lands in.
        column: A source column the table declares, which the checks
          deliver values in.
        delivered: The name this partition's delivery was downloaded as.
        stored: The name that delivery's rows carry.
        outside: Stored names whose rows the partition must never touch.
    """

    assets: Sequence[dagster.AssetsDefinition]
    partition_key: Union[str, dagster.MultiPartitionKey]
    file_name_column: str
    column: str
    delivered: str
    stored: str
    outside: Sequence[str]


Check = Callable[[Report, pathlib.Path], None]


def _asset(report: Report, suffix: str) -> dagster.AssetsDefinition:
    """The report's asset whose name ends `suffix`."""
    return next(
        asset
        for asset in report.assets
        if asset.key.to_user_string().endswith(suffix)
    )


def load(
    report: Report,
    table: Table,
    tmp_path: pathlib.Path,
    values: Sequence[str],
) -> dict[str, object]:
    """One run of the report's partition, delivering `values`, and the
    table materialization's metadata.

    The S3 and Snowflake assets are invoked directly, so no instance's event
    log is written and nothing is left for the collector to close.
    """
    gzipped = tmp_path / f"{len(table.objects)}.csv.gz"
    with gzip.open(gzipped, "wt", newline="") as csv_file:
        csv.writer(csv_file).writerows(
            [
                [report.column, "undeclared"],
                *([value, "x"] for value in values),
            ]
        )
    s3_resource = mock.Mock()
    s3_resource.get_client.return_value.upload_file.side_effect = (
        lambda local_path, _bucket, key: table.objects.update(
            {key: pathlib.Path(local_path)}
        )
    )
    snowflake = mock.MagicMock()
    connection = snowflake.get_connection.return_value.__enter__.return_value
    connection.rollback.side_effect = table.rollback
    # Closed on exit, so its instance is not left for the collector to close
    # while another test writes.
    with dagster.build_asset_context(
        partition_key=report.partition_key
    ) as context, mock.patch(_CLIENT) as client_class:
        client_class.return_value.execute_domain_script.side_effect = (
            table.execute
        )
        _asset(report, "_in_s3_bucket")(context, s3_resource, gzipped)
        result = _asset(report, "_snowflake_table")(
            context,
            s3_resource,
            snowflake,
            tmp_path / report.delivered,
            gzipped,
        )
    assert isinstance(result, dagster.MaterializeResult)
    return dict(result.metadata or {})


def _holding(report: Report, stored: Sequence[str]) -> Table:
    """A table with one row per stored name."""
    return Table(
        [
            {report.file_name_column: name, report.column: "old"}
            for name in stored
        ]
    )


def a_rerun_leaves_the_row_count_unchanged(
    report: Report, tmp_path: pathlib.Path
) -> None:
    """Tests two runs of one delivery load it once."""
    table = _holding(report, report.outside)
    load(report, table, tmp_path, ["a", "b"])
    metadata = load(report, table, tmp_path, ["a", "b"])

    assert table.names(report.file_name_column).count(report.stored) == 2
    assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (2, 2)
    assert metadata["net_rows"] == 0


def a_changed_resend_replaces_its_rows(
    report: Report, tmp_path: pathlib.Path
) -> None:
    """Tests a resend's rows replace the first delivery's, even rows the
    earlier load stored under the archived name."""
    table = _holding(report, [report.delivered, *report.outside])
    load(report, table, tmp_path, ["a", "b"])
    load(report, table, tmp_path, ["c"])

    assert [
        row[report.column]
        for row in table.rows
        if row[report.file_name_column] not in report.outside
    ] == ["c"]


def an_empty_file_clears_the_scope(
    report: Report, tmp_path: pathlib.Path
) -> None:
    """Tests a delivery with a header and no rows empties its partition."""
    table = _holding(report, report.outside)
    load(report, table, tmp_path, ["a"])
    metadata = load(report, table, tmp_path, [])

    assert table.names(report.file_name_column) == list(report.outside)
    assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (1, 0)


def a_failure_rolls_back(report: Report, tmp_path: pathlib.Path) -> None:
    """Tests a failed copy leaves the rows its delete had removed."""
    table = _holding(report, report.outside)
    load(report, table, tmp_path, ["a"])
    before = list(table.rows)
    table.fail = True

    with pytest.raises(RuntimeError, match="COPY failed"):
        load(report, table, tmp_path, ["b"])

    assert table.rows == before


def nothing_outside_the_scope_is_touched(
    report: Report, tmp_path: pathlib.Path
) -> None:
    """Tests every other date's, merchant's and unparsed name's rows stay."""
    table = _holding(report, report.outside)
    metadata = load(report, table, tmp_path, ["a"])

    assert table.names(report.file_name_column) == [
        *report.outside,
        report.stored,
    ]
    assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (0, 1)
    assert metadata["source_files"] == dagster.MetadataValue.json(
        [report.stored]
    )


CHECKS: Final[tuple[Check, ...]] = (
    a_rerun_leaves_the_row_count_unchanged,
    a_changed_resend_replaces_its_rows,
    an_empty_file_clears_the_scope,
    a_failure_rolls_back,
    nothing_outside_the_scope_is_touched,
)
