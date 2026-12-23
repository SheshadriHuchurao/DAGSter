"""In this module is the loading the SFTP report families share.

`_gxo_family` and `_unis_family` are the same pipeline from the gzip onward:
upload one object to S3, then `COPY INTO` one table from it, then delete the
run's download directory. Only that tail is here, and `build_loading_assets`
lets a family with several files a partition supply its own upload and load.
A family that passes a `Replacement` replaces its partition's rows instead of
appending them, so a re-run or a changed resend never duplicates a row.

What stays in each family is what genuinely differs: how a delivery is found
and parsed. GXO reads a CSV out of one shared `/Received` directory for two
sites; UNIS reads a workbook sheet out of a directory per report and falls
back to that report's archive.

Asset keys, compute kinds and partition definitions are passed in rather
than decided here, so a family's assets are built exactly as they would be
in the family's own module.
"""

import csv
import dataclasses
import functools
import gzip
import pathlib
import shutil
from collections.abc import Callable, Sequence
from typing import Any, Final, TypeAlias, Union

import dagster_snowflake
import snowflake.connector as snowflake_connector
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, partition_utils
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

PartitionDefBuilder: TypeAlias = Callable[
    [dagster.AssetExecutionContext], division.PartitionDef
]

# Split so a partition with several files gets one `COPY` each, and each
# script's result is read on its own; one connection keeps them one
# transaction.
DELETE_SCRIPT: Final = "delete_partition_rows"
COPY_SCRIPT: Final = "copy_partition_file"
COMMIT_SCRIPT: Final = "commit_partition_rows"
CURRENT_SCHEMA_SCRIPT: Final = "select_current_schema"

_LOADED_AT_COLUMN: Final = "_loaded_at"


def _as_downloaded(file_name: str) -> str:
    """A delivered name stored exactly as it was downloaded."""
    return file_name


@dataclasses.dataclass(frozen=True)
class Replacement:
    """Which rows a partition's load replaces, and what it stamps on them.

    Attributes:
        columns: The table's source columns, in its order. The CSV's
          header is mapped onto them by name.
        file_name_column: The column the delivered name is stamped in.
        scope: The conditions only the partition's rows meet, given the
          context and the names being stored; see `name_starts_with_sql`
          and `name_in_sql`.
        delivered_name: The name a download is stored under.
    """

    columns: Sequence[str]
    file_name_column: str
    scope: Callable[
        [dagster.AssetExecutionContext, Sequence[str]], Sequence[str]
    ]
    delivered_name: Callable[[str], str] = _as_downloaded


@dataclasses.dataclass(frozen=True)
class OneFileLoad:
    """How a family with one gzipped file a partition loads it.

    Attributes:
        partition_def: Where this partition's object lives. Defaults to the
          date layout; a multi-partitioned family passes its own.
        replacement: The partition's scope, for a load that replaces it
          rather than appending.
    """

    partition_def: PartitionDefBuilder | None = None
    replacement: Replacement | None = None


# Every statement's result rows, in order, as `execute_domain_script`
# returns them.
StatementResults: TypeAlias = Sequence[Union[dict[Any, Any], tuple[Any, ...]]]


def _date_partition_def(
    data_set: division.PartitionedDataSetDef,
    context: dagster.AssetExecutionContext,
) -> division.PartitionDef:
    """This partition's object, for a family keyed by date alone."""
    return partition_utils.build_partition_def(data_set, context.partition_key)


@dataclasses.dataclass(frozen=True)
class TableLoad:
    """What a `Loading.load` is handed, inside its Snowflake connection.

    Attributes:
        context: The `_snowflake_table` asset's context.
        client: The report's Snowflake client.
        connection: The client's connection, for a load that needs its own
          transaction.
        downloaded: The `_local` asset's output.
        gzipped: The `_gzipped` asset's output.
    """

    context: dagster.AssetExecutionContext
    client: sn_snowflake.Client
    connection: snowflake_connector.SnowflakeConnection
    downloaded: Any
    gzipped: Any


@dataclasses.dataclass(frozen=True)
class Loading:
    """How a partition's gzipped files reach S3 and then the table.

    Attributes:
        uploads: Each object of the partition and the local file it is
          uploaded from, given the context and the `_gzipped` output.
        load: The load into the table, which may return the materialization
          with its metadata and check results.
        check_specs: The checks `load` reports on the table asset.
    """

    uploads: Callable[
        [dagster.AssetExecutionContext, Any],
        Sequence[tuple[division.PartitionDef, pathlib.Path]],
    ]
    load: Callable[[TableLoad], Union[dagster.MaterializeResult, None]]
    check_specs: Sequence[dagster.AssetCheckSpec] = ()


def build_downstream_assets(
    identifier: str,
    partitions_def: dagster.PartitionsDefinition,
    data_set: division.PartitionedDataSetDef,
    download_dir: Callable[[dagster.AssetExecutionContext], pathlib.Path],
    load: OneFileLoad = OneFileLoad(),
) -> list[dagster.AssetsDefinition]:
    """One report's `_in_s3_bucket` and `_snowflake_table` assets, for one
    gzipped file per partition, appended with the standard `COPY INTO`
    unless `load.replacement` says which rows it replaces.

    Args:
        identifier: The report's table name, which names both assets.
        partitions_def: The family's partitions definition.
        data_set: The data set the rows land in, which is also the S3 prefix.
        download_dir: The run's own download directory, removed once the
          rows are published. Taken as a callable because each family scopes
          that directory differently.
        load: Where the partition's object lives and whether its load
          replaces the partition's rows.

    Returns:
        The two assets, in dependency order.
    """
    partition_def = load.partition_def or functools.partial(
        _date_partition_def, data_set
    )
    return build_loading_assets(
        identifier,
        partitions_def,
        data_set,
        download_dir,
        (
            _one_file_loading(partition_def)
            if load.replacement is None
            else _replacing_loading(data_set, partition_def, load.replacement)
        ),
    )


def build_loading_assets(
    identifier: str,
    partitions_def: dagster.PartitionsDefinition,
    data_set: division.PartitionedDataSetDef,
    download_dir: Callable[[dagster.AssetExecutionContext], pathlib.Path],
    loading: Loading,
) -> list[dagster.AssetsDefinition]:
    """One report's `_in_s3_bucket` and `_snowflake_table` assets, for a
    family that uploads or loads its own way, e.g. several files a
    partition.

    Returns:
        The two assets, in dependency order.
    """
    table_name = f"{identifier}_snowflake_table"

    @dagster.asset(
        name=f"{identifier}_in_s3_bucket",
        compute_kind=constants.S3,
        partitions_def=partitions_def,
        ins={"gzipped_file_path": dagster.AssetIn(f"{identifier}_gzipped")},
    )
    def report_in_s3_bucket(
        context: dagster.AssetExecutionContext,
        s3_resource: s3.S3Resource,
        gzipped_file_path: Any,
    ) -> None:
        """A delivered report's CSV file in an S3 bucket."""
        # `s3_resource` and its `constants.BUCKET` default, rather than the
        # newer `new_s3_resource` and `DAGSTER_AWS_BUCKET`, because
        # `snowflake.Client.create_stage` hardcodes that same bucket and
        # takes this resource. The upload target and the stage the
        # `COPY INTO` reads have to agree, and the newer pair belongs to the
        # `create_stage_from_env_vars` path this does not use.
        for object_def, local_path in loading.uploads(
            context, gzipped_file_path
        ):
            utils.upload_file_to_s3(s3_resource, object_def, local_path)

    @dagster.asset(
        name=table_name,
        compute_kind=constants.SNOWFLAKE,
        partitions_def=partitions_def,
        deps=[report_in_s3_bucket],
        ins={
            "downloaded_file_path": dagster.AssetIn(f"{identifier}_local"),
            "gzipped_file_path": dagster.AssetIn(f"{identifier}_gzipped"),
        },
        check_specs=list(loading.check_specs),
    )
    def report_snowflake_table(
        context: dagster.AssetExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
        downloaded_file_path: Any,
        gzipped_file_path: Any,
    ) -> dagster.MaterializeResult:
        """A delivered report's rows in a Snowflake table."""
        with snowflake.get_connection() as connection:
            result = loading.load(
                TableLoad(
                    context,
                    sn_snowflake.Client(
                        context.log, s3_resource, data_set, connection
                    ),
                    connection,
                    downloaded_file_path,
                    gzipped_file_path,
                )
            )
        # Only this run reads this directory and the rows are published by
        # now, so nothing else can want it. A failed run's copy is
        # deliberately left behind, for inspection.
        shutil.rmtree(download_dir(context), ignore_errors=True)
        return result or dagster.MaterializeResult()

    return [report_in_s3_bucket, report_snowflake_table]


def _one_file_loading(partition_def: PartitionDefBuilder) -> Loading:
    """The standard loading: the partition's one object, copied with
    `copy_file_into_table`."""

    def load(table_load: TableLoad) -> None:
        # `local_file_path` selects the header based column mapping, so
        # a column reordered at the source still lands in the right
        # place and one added or renamed is reported as a warning rather
        # than silently shifting every later column along. The first
        # argument populates `_file_name`, and it is the name the 3PL
        # delivered - not the intermediate CSV's - so a row can be
        # traced back to its delivery.
        #
        # The name is escaped because it comes from a third party's file
        # drop and this method interpolates it into a single-quoted SQL
        # literal unescaped: an apostrophe in a delivered name would
        # otherwise terminate the literal and break the `COPY`. A name
        # without one is unchanged, so this alters no existing load.
        table_load.client.copy_file_into_table(
            utils.escape_sql_literal(table_load.downloaded.name),
            partition_def(table_load.context),
            local_file_path=table_load.gzipped,
        )

    return Loading(
        uploads=lambda context, gzipped: [(partition_def(context), gzipped)],
        load=load,
    )


@dataclasses.dataclass(frozen=True)
class ReplacingFile:
    """One file a replacing load copies.

    Attributes:
        object_def: Its object in S3.
        file_name: The name its rows are stored under.
        gzipped: Its local gzipped CSV, whose header maps its columns.
    """

    object_def: division.PartitionDef
    file_name: str
    gzipped: pathlib.Path


def _replacing_loading(
    data_set: division.PartitionedDataSetDef,
    partition_def: PartitionDefBuilder,
    replacement: Replacement,
) -> Loading:
    """The partition's one object replacing every row of its scope."""

    def load(table_load: TableLoad) -> dagster.MaterializeResult:
        return replace_files(
            table_load,
            data_set,
            replacement,
            [
                ReplacingFile(
                    partition_def(table_load.context),
                    replacement.delivered_name(table_load.downloaded.name),
                    table_load.gzipped,
                )
            ],
        )

    return Loading(
        uploads=lambda context, gzipped: [(partition_def(context), gzipped)],
        load=load,
    )


def replace_files(
    table_load: TableLoad,
    data_set: division.PartitionedDataSetDef,
    replacement: Replacement,
    files: Sequence[ReplacingFile],
    bucket: str = constants.BUCKET,
) -> dagster.MaterializeResult:
    """Every row of the partition's scope replaced by `files` in one
    transaction. `bucket` holds the objects named in logs and metadata."""
    context = table_load.context
    table_load.client.create_table_declare_schema()
    replaced = Replaced(
        destination_table(table_load.client, data_set),
        [file.file_name for file in files],
        [s3_uri(file.object_def, bucket) for file in files],
        scope_sql(replacement, context, [file.file_name for file in files]),
    )
    replaced.log_start(context)
    results = run_in_transaction(
        table_load,
        [
            (
                DELETE_SCRIPT,
                {
                    "table_name": str(data_set.data_set_name),
                    "scope": replaced.scope,
                },
            ),
            *[
                (COPY_SCRIPT, copy_fields(data_set, replacement, file))
                for file in files
            ],
            (COMMIT_SCRIPT, {}),
        ],
    )
    return dagster.MaterializeResult(
        metadata=replaced.metadata(
            context,
            rows_deleted(results[0]),
            sum(rows_loaded(copied) for copied in results[1:-1]),
        )
    )


def run_in_transaction(
    table_load: TableLoad, scripts: Sequence[tuple[str, dict[str, str]]]
) -> list[StatementResults]:
    """Runs domain scripts that open and commit one transaction between
    them, rolling it back however they end short of the commit.

    Returns:
        Each script's statements' result rows, in order.
    """
    results: list[StatementResults] = []
    committed = False
    try:
        for script, fields in scripts:
            results.append(
                table_load.client.execute_domain_script(script, fields)
            )
        committed = True
    finally:
        # The connection is not closed on any exception, so an open
        # transaction would otherwise hold the table's lock.
        if not committed:
            table_load.connection.rollback()
    return results


def destination_table(
    client: sn_snowflake.Client, data_set: division.PartitionedDataSetDef
) -> str:
    """The table's `DATABASE.SCHEMA.TABLE`, as the session resolves it."""
    ((database, schema),) = client.execute_domain_script(CURRENT_SCHEMA_SCRIPT)
    return f"{database}.{schema}.{str(data_set.data_set_name).upper()}"


def s3_uri(
    object_def: division.PartitionDef, bucket: str = constants.BUCKET
) -> str:
    """Where an object lives, as an `s3://` URI."""
    return f"s3://{bucket}/{object_def.path}"


def _rows(results: StatementResults) -> list[tuple[Any, ...]]:
    """Result rows as tuples, whichever cursor returned them."""
    return [
        tuple(row.values()) if isinstance(row, dict) else row
        for row in results
    ]


def rows_deleted(results: StatementResults) -> int:
    """A `DELETE`'s count: its script's last result row."""
    return int(_rows(results)[-1][0])


def rows_loaded(results: StatementResults) -> int:
    """The rows a `COPY` loaded, `rows_loaded` being each file row's fourth
    value. A `COPY` that read no file answers with one message and none."""
    return sum(int(row[3]) for row in _rows(results) if len(row) > 3)


def rows_changed(results: StatementResults) -> tuple[int, int]:
    """The rows a one-script replace deleted and loaded, from its results in
    statement order: `BEGIN`, the `DELETE`'s count, the `COPY`'s rows, then
    `COMMIT`."""
    rows = _rows(results)
    return int(rows[1][0]), rows_loaded(rows[2:-1])


@dataclasses.dataclass(frozen=True)
class Replaced:
    """What one replacing load read and where it wrote, for its logs and
    its materialization's metadata.

    Attributes:
        table: The destination, as `DATABASE.SCHEMA.TABLE`.
        source_files: The stored names of the files loaded.
        s3_objects: The objects they were copied from.
        scope: The condition the replaced rows met.
    """

    table: str
    source_files: Sequence[str]
    s3_objects: Sequence[str]
    scope: str

    def log_start(self, context: dagster.AssetExecutionContext) -> None:
        """Logs what is about to be replaced, and with what."""
        context.log.info(
            f"Replacing {self.table} rows of {context.partition_key} with "
            f"{list(self.source_files)} from {list(self.s3_objects)}"
        )
        context.log.debug(f"Scope: {self.scope}")

    def metadata(
        self,
        context: dagster.AssetExecutionContext,
        deleted: int,
        loaded: int,
    ) -> dict[str, Any]:
        """Logs the rows Snowflake reports changed, warning when fewer are
        left, and returns them with the rest as metadata."""
        message = (
            f"{self.table}: deleted {deleted}, loaded {loaded}, "
            f"net {loaded - deleted:+d}"
        )
        if loaded == 0:
            context.log.warning(f"{message}; the partition is now empty")
        elif deleted > loaded:
            context.log.warning(f"{message}; the partition shrank")
        else:
            context.log.info(message)
        return {
            "source_files": dagster.MetadataValue.json(
                list(self.source_files)
            ),
            "s3_objects": dagster.MetadataValue.json(list(self.s3_objects)),
            "table": self.table,
            "partition_key": str(context.partition_key),
            "scope": self.scope,
            "rows_deleted": deleted,
            "rows_loaded": loaded,
            "net_rows": loaded - deleted,
        }


def copy_fields(
    data_set: division.PartitionedDataSetDef,
    replacement: Replacement,
    file: ReplacingFile,
) -> dict[str, str]:
    """The fields of `copy_partition_file.sql` for one file, its header
    mapped by name onto the table's columns."""
    positions = {
        name.strip().lower(): position
        for position, name in enumerate(csv_header(file.gzipped), start=1)
    }
    return {
        "table_name": str(data_set.data_set_name),
        "stage_name": str(data_set.data_set_name),
        "columns": ", ".join(
            [
                *replacement.columns,
                _LOADED_AT_COLUMN,
                replacement.file_name_column,
            ]
        ),
        "expressions": ", ".join(
            [
                *(
                    f"${positions[column]}" if column in positions else "NULL"
                    for column in replacement.columns
                ),
                "metadata$start_scan_time",
                sql_literals([file.file_name]),
            ]
        ),
        "object_name": sql_literals(
            [str(file.object_def.path_relative_to_data_set)]
        ),
    }


def scope_sql(
    replacement: Replacement,
    context: dagster.AssetExecutionContext,
    file_names: Sequence[str],
) -> str:
    """The condition only this partition's rows meet."""
    return " AND ".join(replacement.scope(context, file_names))


def csv_header(gzipped_file_path: pathlib.Path) -> list[str]:
    """The column names a gzipped CSV's first line carries."""
    with gzip.open(gzipped_file_path, "rt", newline="") as csv_file:
        return next(csv.reader(csv_file), [])


def sql_literals(values: Sequence[str]) -> str:
    """Snowflake string literals, comma separated, with each backslash and
    quote escaped so a delivered name cannot end its literal."""
    return ", ".join(
        "'" + utils.escape_sql_literal(value.replace("\\", "\\\\")) + "'"
        for value in values
    )


def name_starts_with_sql(column: str, prefix: str) -> str:
    """SQL for a stored file name starting with `prefix`, e.g. the stem and
    date a partition's deliveries share.

    Sargable, so Snowflake can prune on the column's per-partition range.
    """
    return f"STARTSWITH({column}, {sql_literals([prefix])})"


def name_in_sql(column: str, file_names: Sequence[str]) -> str:
    """SQL for a stored file name being one of `file_names`."""
    return f"{column} IN ({sql_literals(file_names)})"


def select_delivered_file(
    context: dagster.AssetExecutionContext,
    directories: tuple[pathlib.Path, ...],
    matching_names: Callable[[pathlib.Path], list[str]],
    *,
    pattern: str,
    not_found_hint: str,
) -> pathlib.Path:
    """The remote path of one report's delivery, searching in order.

    Args:
        context: The executing asset's context, for its logger and the
          partition being loaded.
        pattern: The report's glob, for the messages.
        directories: Searched in order, first match wins.
        matching_names: This report's names in one directory, ordered so the
          last is the delivery to load. Each family orders differently -
          UNIS by `st_mtime`, GXO by name, whose embedded timestamp makes
          that chronological.
        not_found_hint: Appended to the error when nothing is found. Each
          family has a different likeliest cause - UNIS's siblings move a
          delivery out of the inbox, while GXO's archive ages files out.

    Returns:
        The remote path, in whichever directory held it.

    Raises:
        ValueError: When no directory holds the partition's delivery.
          Failing the partition is deliberate: the run is visible as a
          failed partition and can be re-run once the delivery lands.
    """
    searched = []
    for directory in directories:
        names = matching_names(directory)
        searched.append(f"{directory} ({len(names)} match)")
        if not names:
            continue
        if len(names) > 1:
            # One report delivers once a day, so two files for one date are
            # a resend; only the last is loaded, per `matching_names`.
            context.log.warning(
                f"{len(names)} files match `{pattern}` for "
                f"{context.partition_key} in {directory}: {names}. "
                "Loading the last of them."
            )
        context.log.info(f"Found `{names[-1]}` in {directory}")
        return directory / names[-1]
    raise ValueError(
        f"No file matching `{pattern}` for {context.partition_key}. "
        f"Searched {', '.join(searched)}. {not_found_hint}"
    )
