"""Assets that load each Walmart shared table through S3 into Snowflake."""

import concurrent.futures
import dataclasses
import pathlib
import re
import tempfile
import uuid
from typing import NamedTuple, Optional

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import division, env_id, utils

from .. import _api, _constants, _parquet, _snowflake

_COLUMNS_CHECK = "columns_match_walmart"


class LoadConfig(dagster.Config):
    """Run options. full_reload stages every file of an incremental table."""

    full_reload: bool = False


def build_assets(
    shared_table: _constants.SharedTable,
) -> list[dagster.AssetsDefinition]:
    """The two assets that land one shared table in Snowflake."""
    prefix = shared_table.asset_prefix
    tags = {_constants.FEED_TAG: shared_table.feed.code}

    @dagster.asset(
        name=f"{prefix}_files_s3",
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.S3,
        tags=tags,
    )
    def files_s3(
        context: dagster.AssetExecutionContext,
        config: LoadConfig,
        new_s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> _snowflake.StagedLoad:
        """The shared table's current Parquet files, copied into S3."""
        return stage_snapshot(
            context,
            (new_s3_resource, snowflake),
            shared_table,
            config.full_reload,
        )

    @dagster.asset(
        name=f"{prefix}_snowflake",
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.SNOWFLAKE,
        tags=tags,
        ins={"staged": dagster.AssetIn(key=f"{prefix}_files_s3")},
        check_specs=[
            dagster.AssetCheckSpec(_COLUMNS_CHECK, asset=f"{prefix}_snowflake")
        ],
        # Serializes the loads of one table, once the deployment sets a limit.
        pool=f"{prefix}_load",
    )
    def snowflake_table(
        context: dagster.AssetExecutionContext,
        staged: _snowflake.StagedLoad,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.MaterializeResult:
        """The shared table in Walmart's columns, and the raw row if kept."""
        return load_snapshot(context, snowflake, shared_table, staged)

    return [files_s3, snowflake_table]


ASSETS = [
    asset
    for shared_table in _constants.ALL_SHARED_TABLES
    for asset in build_assets(shared_table)
]


def stage_snapshot(
    context: dagster.AssetExecutionContext,
    resources: tuple[s3.S3Resource, dagster_snowflake.SnowflakeResource],
    shared_table: _constants.SharedTable,
    full_reload: bool = False,
) -> _snowflake.StagedLoad:
    """The table's current files, or its changed files, copied to S3."""
    client, share, schema = _open_share(context, shared_table.feed)
    name = f"{share}.{schema}.{shared_table.table}"
    snapshot = client.query_table(share, schema, shared_table.table)
    # Before any change query, so removals in an empty snapshot delete nothing.
    if not snapshot.files and not shared_table.may_be_empty:
        raise RuntimeError(
            f"{name} returned no files at version {snapshot.version}. The "
            f"Snowflake table keeps its rows and its recorded version."
        )
    replace_values: tuple[str, ...] = ()
    last_version = None
    if shared_table.replace_by is not None:
        if not full_reload:
            last_version = _last_loaded_version(
                context, resources[1], shared_table
            )
        # Initial loads have no baseline. Full reloads must include older
        # corrections.
        snapshot, replace_values = _changed_part(
            client,
            (share, schema, shared_table),
            snapshot,
            last_version,
            None if last_version is None else shared_table.recent_values,
        )
    elif not snapshot.files:
        context.log.warning(f"{name} is empty. The Snowflake table empties.")

    # A new folder for each attempt, so a retry never loads an earlier file.
    run_path = f"{context.run_id}-{uuid.uuid4().hex[:12]}"
    folder = f"{env_scoped_prefix(shared_table)}/{run_path}"
    links = _api.FileLinks(
        client, (share, schema, shared_table.table), snapshot
    )
    totals = _stage_files(links, snapshot, resources[0], folder)
    if totals.change_rows_dropped:
        context.log.warning(
            f"Removed {totals.change_rows_dropped} change data feed row(s) "
            f"from {name}."
        )
    context.log.info(
        f"Staged {len(snapshot.files)} file(s), {totals.total_bytes} bytes, "
        f"{totals.rows} row(s) of {name} at "
        f"s3://{common_constants.NEW_AWS_BUCKET}/{folder}/"
    )
    context.add_output_metadata(
        {
            "source_table": name,
            "table_version": snapshot.version,
            "file_count": len(snapshot.files),
            "total_bytes": totals.total_bytes,
            "rows_staged": totals.rows,
            "change_rows_dropped": totals.change_rows_dropped,
            "replace_values": len(replace_values),
            "s3_folder": folder,
        }
    )
    return _snowflake.StagedLoad(
        run_path=run_path,
        table_version=snapshot.version,
        columns=snapshot.columns,
        replace_values=replace_values,
        file_count=len(snapshot.files),
        replace_from=shared_table.replace_by is not None
        and last_version is None,
    )


def load_snapshot(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    shared_table: _constants.SharedTable,
    staged: _snowflake.StagedLoad,
) -> dagster.MaterializeResult:
    """The Snowflake table, with the staged rows in place of the old ones."""
    # The IO manager keeps one staged load for each asset, for all runs. An
    # overlapping run can replace it. A re-execution reuses an earlier run's.
    owners = tuple(f"{run_id}-" for run_id in _lineage_run_ids(context))
    if not staged.run_path.startswith(owners):
        raise RuntimeError(
            f"The staged files of {shared_table.table} come from another run. "
            f"Run {shared_table.asset_prefix}_files_s3 again in this run."
        )
    with snowflake.get_connection() as connection:
        client = _snowflake.Client(context.log, connection, shared_table.feed)
        changes = client.create_table(shared_table, staged.columns)
        rows_loaded: Optional[int] = 0
        if shared_table.replace_by is not None and not staged.replace_values:
            context.log.info(
                f"No changed {shared_table.replace_by} values. The rows of "
                f"{shared_table.snowflake_qualified_table} stay the same."
            )
            client.record_loaded_version(shared_table, staged.table_version)
        else:
            client.create_stage_from_env_vars(
                env_scoped_prefix(shared_table), shared_table.stage
            )
            # The replace records the version in its own transaction.
            rows_loaded = client.replace(shared_table, staged)
    return dagster.MaterializeResult(
        metadata={
            "table": shared_table.snowflake_qualified_table,
            "table_version": staged.table_version,
            "replace_values": len(staged.replace_values),
            "rows_loaded": -1 if rows_loaded is None else rows_loaded,
        },
        check_results=[_columns_check(changes)],
    )


def env_scoped_prefix(shared_table: _constants.SharedTable) -> str:
    """The S3 prefix after the environment, so environments stay apart."""
    return f"{env_id.path.as_posix()}/{shared_table.s3_prefix}"


def _open_share(
    context: dagster.AssetExecutionContext, feed: _constants.Feed
) -> tuple[_api.Client, str, str]:
    """A client for the feed's profile, and the share and schema it reads.

    A profile for another country causes an error before staging.
    """
    client = _api.Client(_api.load_profile(feed.profile_env_var), context.log)
    share, schema = client.locate()
    if not share.startswith(feed.share_prefix):
        raise RuntimeError(
            f"{feed.profile_env_var} opens share {share}, but the "
            f"{feed.code!r} feed needs a share that starts with "
            f"{feed.share_prefix!r}. Nothing was staged."
        )
    return client, share, schema


def _lineage_run_ids(context: dagster.AssetExecutionContext) -> set[str]:
    """The ids of this run and of each run that it re-executes."""
    ids: set[str] = set()
    run: Optional[dagster.DagsterRun] = context.run
    while run is not None and run.run_id not in ids:
        ids.add(run.run_id)
        parent = run.parent_run_id
        run = context.instance.get_run_by_id(parent) if parent else None
    return ids


def _columns_check(
    changes: _snowflake.SchemaChanges,
) -> dagster.AssetCheckResult:
    """A warning that names the columns Walmart added or dropped."""
    return dagster.AssetCheckResult(
        check_name=_COLUMNS_CHECK,
        passed=not changes.added and not changes.vanished,
        severity=dagster.AssetCheckSeverity.WARN,
        metadata={
            "added_columns": ", ".join(changes.added) or "-",
            "vanished_columns": ", ".join(changes.vanished) or "-",
        },
    )


def _last_loaded_version(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    shared_table: _constants.SharedTable,
) -> Optional[int]:
    """The table version of the last load, or None if there is no table."""
    with snowflake.get_connection() as connection:
        client = _snowflake.Client(context.log, connection, shared_table.feed)
        if not client.table_columns(shared_table):
            return None
        return client.last_loaded_version(shared_table)


def _changed_part(
    client: _api.Client,
    where: tuple[str, str, _constants.SharedTable],
    snapshot: _api.TableSnapshot,
    last_version: Optional[int],
    recent: Optional[int] = None,
) -> tuple[_api.TableSnapshot, tuple[str, ...]]:
    """The snapshot cut to the changed values, and those values.

    No last version means every file. ``recent`` keeps the latest values only.
    """
    share, schema, shared_table = where
    column = shared_table.replace_by
    if column is None or column not in snapshot.partition_types:
        raise ValueError(
            f"{shared_table.table}: {column!r} is not a partition column, so "
            f"it cannot select files."
        )
    by_file = {f.id: f.partition_values.get(column) for f in snapshot.files}
    if None in by_file.values():
        raise ValueError(
            f"{shared_table.table} has a file with no {column} value. No "
            f"DELETE can match its rows, so a reload would copy them twice."
        )
    wanted: Optional[set[str]] = None
    if last_version is not None:
        wanted = set()
        if last_version < snapshot.version:
            wanted = client.changed_values(
                (share, schema, shared_table.table),
                (last_version + 1, snapshot.version),
                column,
            )
    kept = sorted({str(value) for value in by_file.values()})
    if recent is not None:
        kept = kept[-recent:]
        wanted = set(kept) if wanted is None else wanted
    if wanted is not None and kept:
        # Walmart deleted a changed value that has no files in the kept range,
        # so its rows go. An older value left the rolling window. It stays.
        wanted = {value for value in wanted if value >= kept[0]}
    files = tuple(
        f for f in snapshot.files if wanted is None or by_file[f.id] in wanted
    )
    values = (
        wanted if wanted is not None else {str(by_file[f.id]) for f in files}
    )
    return dataclasses.replace(snapshot, files=files), tuple(sorted(values))


class _StageTotals(NamedTuple):
    """The totals over all staged files of one table."""

    total_bytes: int
    rows: int
    change_rows_dropped: int


def _stage_files(
    links: _api.FileLinks,
    snapshot: _api.TableSnapshot,
    s3_resource: s3.S3Resource,
    folder: str,
) -> _StageTotals:
    """The totals of all files. A failure cancels the files not begun."""
    with tempfile.TemporaryDirectory() as temp_dir:
        target = (folder, pathlib.Path(temp_dir))
        pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=_constants.STAGE_WORKERS
        )
        try:
            futures = [
                pool.submit(
                    _stage_one, links, snapshot, s3_resource, target, item
                )
                for item in enumerate(snapshot.files)
            ]
            results = [
                future.result()
                for future in concurrent.futures.as_completed(futures)
            ]
        finally:
            pool.shutdown(wait=True, cancel_futures=True)
    return _StageTotals(
        sum(result.total_bytes for result in results),
        sum(result.rows for result in results),
        sum(result.change_rows_dropped for result in results),
    )


def _stage_one(
    links: _api.FileLinks,
    snapshot: _api.TableSnapshot,
    s3_resource: s3.S3Resource,
    target: tuple[str, pathlib.Path],
    item: tuple[int, _api.SharedFile],
) -> _StageTotals:
    """The totals for one file. ``target`` is the S3 and local work folders."""
    folder, work_dir = target
    index, shared_file = item
    file_name = _file_name(index, shared_file.id)
    raw_path = work_dir / f"raw_{file_name}"
    prepared_path = work_dir / file_name
    try:
        total_bytes = links.download(shared_file, raw_path)
        prepared = _parquet.prepare(
            raw_path,
            prepared_path,
            shared_file.partition_values,
            snapshot.partition_types,
        )
        utils.upload_file_to_s3(
            s3_resource,
            _file_def(f"{folder}/{file_name}"),
            prepared_path,
            bucket=common_constants.NEW_AWS_BUCKET,
        )
    finally:
        raw_path.unlink(missing_ok=True)
        prepared_path.unlink(missing_ok=True)
    return _StageTotals(
        total_bytes, prepared.rows, prepared.change_rows_dropped
    )


def _file_name(index: int, file_id: str) -> str:
    """A unique, safe file name for one shared file."""
    safe_id = re.sub(r"[^A-Za-z0-9_-]", "_", file_id)
    return f"{index:05d}_{safe_id}{_constants.PARQUET_SUFFIX}"


def _file_def(key: str) -> division.FileDef:
    """A file definition with the S3 key in ``path``, for the upload."""
    file_def = division.FileDef()
    object.__setattr__(file_def, "path", pathlib.PurePosixPath(key))
    object.__setattr__(file_def, "extension", _constants.PARQUET_SUFFIX)
    return file_def
