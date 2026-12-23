"""In this module is the asset chain that appends one delivered SFTP workbook,
as text, to its own Snowflake table."""

import csv
import dataclasses
import gzip
import pathlib
import re
import shutil
from collections.abc import Collection, Iterator
from typing import Final, Union

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.financial_planning import _constants
from sharkninja.financial_planning.assets import _workbook_reader

SFTP_DIRECTORY: Final = pathlib.Path("/Finance_FP&O_for_Data_Team")
SOURCE_FILE_TAG: Final = "sftp_source_file"
SOURCE_MTIME_TAG: Final = "sftp_source_mtime"
COLUMNS_ARE_DECLARED_CHECK: Final = "columns_are_declared"
ROW_NUMBER_COLUMN: Final = "_row_number"

_DOWNLOAD_ROOT: Final = pathlib.Path("./tmp_financial_planning")
_RUN_ROW_COUNT_SCRIPT: Final = "select_run_row_count"
_MAX_CELLS_REPORTED: Final = 20


@dataclasses.dataclass(frozen=True)
class WorkbookSpec:
    """One delivered workbook and the table it loads into."""

    # The table, which also names every asset.
    table: str
    # Matched exactly.
    file_name: str
    # A workbook can also hold other sheets, some of them hidden.
    sheet_name: str
    # As `_workbook_reader.normalize_column_name` makes them from the header.
    # The job ignores other sheet columns, such as a check formula.
    columns: tuple[str, ...]
    # Loads each row's sheet row, for a sheet whose blank cells mean "as above".
    keeps_row_number: bool = False
    # For a sheet that uses `#N/A` to show that a rate is missing.
    na_loads_as_null: bool = False

    @property
    def file_pattern(self) -> str:
        """The pattern a delivered file name must match."""
        return f"^{re.escape(self.file_name)}$"

    @property
    def asset_keys(self) -> list[dagster.AssetKey]:
        """The keys of the workbook's four assets, the table's last."""
        return [dagster.AssetKey(name) for name in _asset_names(self.table)]


def build_assets(spec: WorkbookSpec) -> list[dagster.AssetsDefinition]:
    """One workbook's four assets, in dependency order."""
    data_set = division.PartitionedDataSetDef(
        _constants.FINANCIAL_PLANNING, spec.table
    )
    local_name, gzipped_name, s3_name, table_name = _asset_names(spec.table)

    @dagster.asset(name=local_name, compute_kind=constants.SFTP)
    def workbook_local(
        context: dagster.AssetExecutionContext,
        finance_planning_sftp_resource: sftp.Resource,
    ) -> pathlib.Path:
        """A delivered workbook on the local file system."""
        remote_path = SFTP_DIRECTORY / _source_file(context, spec)
        expected = _expected_version(
            context, finance_planning_sftp_resource, remote_path
        )
        local_path = utils.download_file_from_sftp(
            context,
            remote_path,
            finance_planning_sftp_resource,
            _download_dir(context, spec),
        )
        # Checked after the download, so a retry never loads a newer file under
        # this run's S3 object. The newer file has its own run.
        actual = _remote_version(
            context, finance_planning_sftp_resource, remote_path
        )
        if actual != expected:
            raise dagster.Failure(
                f"`{remote_path.name}` changed after this run was started "
                f"(modification time {actual}, expected {expected}); the "
                "new version is loaded by its own run"
            )
        return local_path

    @dagster.asset(
        name=gzipped_name,
        ins={"workbook_path": dagster.AssetIn(local_name)},
        check_specs=[
            dagster.AssetCheckSpec(
                name=COLUMNS_ARE_DECLARED_CHECK,
                asset=gzipped_name,
                # Blocking: the load maps columns by name. A missing column
                # loads NULLs that nobody corrects.
                blocking=True,
                description=(
                    "The sheet has each declared column once. The job "
                    "ignores other columns."
                ),
            )
        ],
        output_required=True,
    )
    def workbook_gzipped(
        context: dagster.AssetExecutionContext, workbook_path: pathlib.Path
    ) -> Iterator[Union[dagster.Output, dagster.AssetCheckResult]]:
        """A delivered workbook's sheet as a gzipped CSV file."""
        unreadable = _workbook_reader.unreadable_cells(
            workbook_path,
            spec.sheet_name,
            na_allowed=spec.na_loads_as_null,
            columns=spec.columns,
        )
        if unreadable:
            # pandas reads these cells as empty, so they would load as NULL.
            allowed = " other than `#N/A`" if spec.na_loads_as_null else ""
            raise dagster.Failure(
                description=(
                    f"`{workbook_path.name}` has cells without a value: an "
                    f"Excel error{allowed}, or a formula saved without its "
                    "result"
                ),
                metadata={"cells": unreadable[:_MAX_CELLS_REPORTED]},
            )
        data_frame = _workbook_reader.read_sheet(
            workbook_path, spec.sheet_name
        )
        yield _columns_are_declared(spec, list(data_frame.columns))
        ignored = [c for c in data_frame.columns if c not in spec.columns]
        if ignored:
            context.log.warning(f"Sheet columns not loaded: {ignored}")
        had_rows = not data_frame.empty
        # A row that is blank in every declared column is not data. A check
        # column can extend past the data.
        data_frame = data_frame.loc[:, data_frame.columns.isin(spec.columns)]
        data_frame = data_frame.dropna(how="all")
        # The column check alone fails a sheet with no declared column.
        if data_frame.empty and not (had_rows and data_frame.columns.empty):
            # Fail the run. The freshness check then flags the gap, because
            # an empty delivery is not a load.
            raise dagster.Failure(f"`{workbook_path.name}` has no data rows")
        if spec.keeps_row_number:
            data_frame[ROW_NUMBER_COLUMN] = data_frame.index.astype(str)
        csv_path = utils.write_data_frame_to_csv(
            data_frame,
            _download_dir(context, spec)
            / f"{data_set.data_set_name.hyphenated}.csv",
        )
        yield dagster.Output(
            utils.gzip_file_deterministically(csv_path),
            metadata={"rows": len(data_frame)},
        )

    @dagster.asset(
        name=s3_name,
        compute_kind=constants.S3,
        ins={"gzipped_path": dagster.AssetIn(gzipped_name)},
    )
    def workbook_in_s3_bucket(
        context: dagster.AssetExecutionContext,
        s3_resource: s3.S3Resource,
        gzipped_path: pathlib.Path,
    ) -> None:
        """A delivered workbook's CSV file in an S3 bucket."""
        # `s3_resource` and its default bucket, because the stage that
        # `copy_file_into_table` creates reads that bucket.
        utils.upload_file_to_s3(
            s3_resource, _run_object_def(context, data_set), gzipped_path
        )

    @dagster.asset(
        name=table_name,
        compute_kind=constants.SNOWFLAKE,
        deps=[workbook_in_s3_bucket],
        ins={
            "workbook_path": dagster.AssetIn(local_name),
            "gzipped_path": dagster.AssetIn(gzipped_name),
        },
    )
    def workbook_snowflake_table(
        context: dagster.AssetExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
        workbook_path: pathlib.Path,
        gzipped_path: pathlib.Path,
    ) -> dagster.MaterializeResult:
        """A delivered workbook's rows, appended to a Snowflake table."""
        # Escaped because `copy_file_into_table` puts the name in a SQL
        # literal as it is, and a delivered name can contain a quote.
        file_name = utils.escape_sql_literal(workbook_path.name)
        source_rows = _csv_row_count(gzipped_path)
        run_object = _run_object_def(context, data_set)
        with snowflake.get_connection() as connection:
            client = sn_snowflake.Client(
                context.log, s3_resource, data_set, connection
            )
            required = list(spec.columns)
            if spec.keeps_row_number:
                required.append(ROW_NUMBER_COLUMN)
            _require_columns(client, spec.table, required)
            client.copy_file_into_table(
                file_name, run_object, local_file_path=gzipped_path
            )
            loaded_rows = _run_row_count(
                client,
                spec.table,
                str(run_object.path_relative_to_data_set),
            )
        if loaded_rows != source_rows:
            # Failed, so a load that is short or skipped is never recorded
            # as a delivery and the table's freshness check still flags it.
            raise dagster.Failure(
                description=(
                    f"`{spec.table}` holds {loaded_rows} rows of this run "
                    f"from `{workbook_path.name}`, but its CSV has "
                    f"{source_rows}"
                ),
                metadata={
                    "source_rows": source_rows,
                    "loaded_rows": loaded_rows,
                },
            )
        # The rows are in the table, so nothing reads this run's files again.
        shutil.rmtree(_download_dir(context, spec), ignore_errors=True)
        return dagster.MaterializeResult(
            metadata={
                "source_file": workbook_path.name,
                "source_rows": source_rows,
                "loaded_rows": loaded_rows,
            },
        )

    return [
        workbook_local,
        workbook_gzipped,
        workbook_in_s3_bucket,
        workbook_snowflake_table,
    ]


@dataclasses.dataclass(frozen=True, kw_only=True)
class _RunObjectDef(division.PartitionDef):
    """The S3 object of a run and its retries, `<root run id>.csv.gz`. A retry
    writes the same bytes, so Snowflake's 64-day load history skips it."""

    root_run_id: str

    def __post_init__(self) -> None:
        path_tail = pathlib.Path(f"{self.root_run_id}{self.extension}")
        object.__setattr__(self, "path", self.data_set_def.path / path_tail)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)


def _asset_names(table: str) -> tuple[str, str, str, str]:
    """The names of a workbook's four assets, in dependency order."""
    return (
        f"{table}_local",
        f"{table}_gzipped",
        f"{table}_in_s3_bucket",
        f"{table}_snowflake_table",
    )


def _source_file(
    context: dagster.AssetExecutionContext, spec: WorkbookSpec
) -> str:
    """The name of the file this run loads.

    Raises:
        dagster.Failure: The run tag names a file that is not this spec's,
          for example a workbook that holds the same sheet.
    """
    source_file = context.run.tags.get(SOURCE_FILE_TAG, spec.file_name)
    if not re.match(spec.file_pattern, source_file):
        raise dagster.Failure(
            f"The run tag `{SOURCE_FILE_TAG}` is `{source_file}`, but "
            f"`{spec.table}` loads only `{spec.file_name}`."
        )
    return source_file


def _expected_version(
    context: dagster.AssetExecutionContext,
    sftp_resource: sftp.Resource,
    remote_path: pathlib.Path,
) -> str:
    """The file version, its modification time, that this run loads. An
    untagged run stores it as a tag before download, so retries expect it."""
    expected = context.run.tags.get(SOURCE_MTIME_TAG)
    if expected is None:
        expected = _remote_version(context, sftp_resource, remote_path)
        context.instance.add_run_tags(
            context.run.run_id, {SOURCE_MTIME_TAG: expected}
        )
    return expected


def _remote_version(
    context: dagster.AssetExecutionContext,
    sftp_resource: sftp.Resource,
    remote_path: pathlib.Path,
) -> str:
    """The file's modification time on the SFTP site."""
    client = sftp_resource.get_client()
    try:
        return str(int(client.stat(str(remote_path)).st_mtime or 0))
    finally:
        sftp.close_client(context.log, client)


def _download_dir(
    context: dagster.AssetExecutionContext, spec: WorkbookSpec
) -> pathlib.Path:
    """A directory that only this run of this workbook writes to."""
    return _DOWNLOAD_ROOT / spec.table / context.run.run_id


def _run_object_def(
    context: dagster.AssetExecutionContext,
    data_set: division.PartitionedDataSetDef,
) -> _RunObjectDef:
    """The S3 object of this run and of all its retries."""
    return _RunObjectDef(
        data_set_def=data_set,
        root_run_id=context.run.root_run_id or context.run.run_id,
    )


def _require_columns(
    client: sn_snowflake.Client, table: str, columns: Collection[str]
) -> None:
    """Fails when the table lacks a declared column. NULLs would load.

    Raises:
        dagster.Failure: A column is missing from the table.
    """
    # `copy_file_into_table` creates a missing table. This checks that table
    # and an older table that `CREATE TABLE IF NOT EXISTS` kept.
    client.create_table_declare_schema()
    missing = client.missing_columns(columns)
    if missing:
        raise dagster.Failure(f"`{table}` has no column {missing}")


def _columns_are_declared(
    spec: WorkbookSpec, delivered: list[str]
) -> dagster.AssetCheckResult:
    """Whether the sheet has each declared column once. The check reports
    other columns. The job does not load them."""
    ignored = [name for name in delivered if name not in spec.columns]
    absent = [name for name in spec.columns if name not in delivered]
    repeated = sorted(
        {
            name
            for name in delivered
            if name in spec.columns and delivered.count(name) > 1
        }
    )
    return dagster.AssetCheckResult(
        check_name=COLUMNS_ARE_DECLARED_CHECK,
        passed=not (absent or repeated),
        severity=dagster.AssetCheckSeverity.ERROR,
        metadata={
            "ignored_in_sheet": ignored,
            "absent_from_sheet": absent,
            "repeated_in_sheet": repeated,
        },
    )


def _csv_row_count(gzipped_path: pathlib.Path) -> int:
    """The data rows of a gzipped CSV file with one header row.

    Counted as CSV records, not lines, because a value can contain a line
    break.
    """
    with gzip.open(gzipped_path, "rt", newline="", encoding="utf-8") as file:
        return sum(1 for _ in csv.reader(file)) - 1


def _run_row_count(
    client: sn_snowflake.Client, table: str, object_name: str
) -> int:
    """The rows that this run's own S3 object loaded, from the copy history.
    A skipped retry counts the first load, and no loaded file counts none."""
    rows = client.execute_domain_script(
        _RUN_ROW_COUNT_SCRIPT,
        {"table_name": table, "object_name": object_name},
    )
    return int(rows[0][0]) if rows else 0
