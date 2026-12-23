"""Appends Kyra's S3 export files to Snowflake, oldest first.

COPY loads a file whole or skips it, so the table shows what loaded. See
``kyra.md``.
"""

import csv
import datetime
from collections.abc import Iterable, Sequence
from typing import Any, Final, NamedTuple

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import env_id, utils
from sharkninja.kyra import _constants, _exports, _snowflake

_LOADED: Final = "LOADED"
_HEADER_UNREADABLE: Final = "HEADER_UNREADABLE"
_NOT_IN_COPY_RESULT: Final = "NOT_IN_COPY_RESULT"
_LOAD_COLUMNS: Final = frozenset(
    {"_FILE_NAME", "_FILE_LAST_MODIFIED", "_LOADED_AT"}
)

_FRESHNESS_CHECK: Final = "is_fresh"
_ROW_COUNT_CHECK: Final = "row_count_is_steady"


class FileResult(NamedTuple):
    """One file's load attempt, as COPY reported it."""

    file_name: str
    status: str
    rows_parsed: int
    rows_loaded: int
    errors_seen: int
    first_error: str | None


class ColumnChanges(NamedTuple):
    """How a batch's headers differ from the table."""

    added: list[str]
    missing: list[str]


def build_ingest_asset(feed: _constants.Feed) -> dagster.AssetsDefinition:
    """The asset which appends one Kyra feed's export files to its table."""
    asset_key = dagster.AssetKey([feed.asset_name])
    check_specs = _check_specs(asset_key) if feed.checked else []

    @dagster.asset(
        name=feed.asset_name,
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.SNOWFLAKE,
        check_specs=check_specs,
        retry_policy=_constants.INGEST_RETRY_POLICY,
        # Two overlapping loads could copy the same files twice. The pool
        # needs a limit of 1 set on the deployment to enforce that.
        pool=f"kyra_{feed.asset_name}",
        description=(
            f"Kyra post snapshots from s3://{feed.bucket}/"
            f"{_constants.EXPORT_PREFIX}/, one row per post per file, "
            f"appended to {feed.schema}.{feed.table}."
        ),
    )
    def _ingest(
        context: dagster.AssetExecutionContext,
        new_s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.MaterializeResult:
        s3_client = new_s3_resource.get_client()
        context.log.info(
            "Reading Kyra exports from s3://%s/%s/, writing to %s",
            feed.bucket,
            _constants.EXPORT_PREFIX,
            _target(feed),
        )
        with snowflake.get_connection() as conn:
            client = _snowflake.KyraSnowflakeClient(
                logger=context.log, connection=conn, schema=feed.schema
            )
            _set_up(client, feed, new_s3_resource)
            _copy_columns(client, feed, context)
            loaded, row_counts = _loaded_files(client, feed)
            listed_at = _now()
            listing = _exports.list_exports(s3_client, feed.bucket, listed_at)
            _report_listing(context, feed, listing, loaded)
            pending = _exports.files_to_load(
                listing.exports, loaded, _is_prod()
            )
            _report_pending(context, feed, listing, loaded, pending)
            results, changes = _load(context, client, feed, s3_client, pending)

        metadata = _metadata(listing, pending, results, changes)
        failed = [r for r in results if r.status != _LOADED]
        if failed:
            # Not retried: a bad file fails the same way again. The next
            # scheduled run tries it once more.
            raise dagster.Failure(
                description=(
                    f"{len(failed)} Kyra export file(s) did not load into "
                    f"{_target(feed)}: "
                    f"{', '.join(r.file_name for r in failed)}"
                ),
                metadata=metadata,
                allow_retries=False,
            )
        return dagster.MaterializeResult(
            metadata=metadata,
            check_results=(
                _check_results(listing, listed_at, row_counts, results)
                if feed.checked
                else []
            ),
        )

    return _ingest


def _check_specs(asset_key: dagster.AssetKey) -> list[dagster.AssetCheckSpec]:
    return [
        dagster.AssetCheckSpec(
            name=_FRESHNESS_CHECK,
            asset=asset_key,
            # Blocking: if Kyra stops sending files, the run fails.
            blocking=True,
            description=(
                "Fails when Kyra's newest export landed in S3 more than "
                f"{_constants.MAX_HOURS_STALE} hours ago."
            ),
        ),
        dagster.AssetCheckSpec(
            name=_ROW_COUNT_CHECK,
            asset=asset_key,
            description=(
                "Warns when the newest snapshot holds under "
                f"{_constants.MIN_ROW_RATIO:.0%} of the previous one's rows, "
                "which is what a truncated export looks like."
            ),
        ),
    ]


def _set_up(
    client: _snowflake.KyraSnowflakeClient,
    feed: _constants.Feed,
    new_s3_resource: s3.S3Resource,
) -> None:
    """The schema, file format, table and stage, created if missing."""
    client.create_and_set_schema()
    client.execute_domain_script(
        "create_file_format",
        {"file_format_name": _constants.FILE_FORMAT_NAME},
    )
    client.execute_domain_script("create_table", {"table_name": feed.table})
    client.create_stage_from_resource(
        s3_resource=new_s3_resource,
        bucket=feed.bucket,
        s3_prefix=_constants.EXPORT_PREFIX,
        stage_name=_constants.STAGE_NAME,
    )


def _loaded_files(
    client: _snowflake.KyraSnowflakeClient, feed: _constants.Feed
) -> tuple[dict[str, datetime.datetime | None], dict[str, int]]:
    """Every file in the table: its S3 modified time, and its row count."""
    rows = client.execute_domain_script(
        "select_loaded_files", {"table_name": feed.table}
    )
    files = [_values(row) for row in rows]
    modified = {str(name): _as_utc(time) for name, time, _ in files}
    counts = {str(name): int(count) for name, _, count in files}
    return modified, counts


def _report_listing(
    context: dagster.AssetExecutionContext,
    feed: _constants.Feed,
    listing: _exports.Listing,
    loaded: dict[str, datetime.datetime | None],
) -> None:
    """Warnings for files that need a person to look at them."""
    if listing.unexpected:
        context.log.warning(
            "Not loading %d recent file(s) in s3://%s that look like exports "
            "but do not match the expected name. Has Kyra renamed its "
            "files? %s",
            len(listing.unexpected),
            feed.bucket,
            listing.unexpected,
        )
    if listing.ignored:
        context.log.info(
            "Not loading %d older file(s) in s3://%s whose names are not "
            "exports, such as one-off pulls",
            listing.ignored,
            feed.bucket,
        )
    replaced = _exports.reuploaded(listing.exports, loaded)
    if replaced:
        context.log.warning(
            "Kyra re-uploaded %d file(s) that were already loaded. They are "
            "not reloaded, as that would duplicate a snapshot: %s",
            len(replaced),
            replaced,
        )


def _report_pending(
    context: dagster.AssetExecutionContext,
    feed: _constants.Feed,
    listing: _exports.Listing,
    loaded: dict[str, datetime.datetime | None],
    pending: Sequence[_exports.ExportFile],
) -> None:
    """The files this run loads, or why it loads none."""
    waiting = sum(1 for e in listing.exports if e.name not in loaded)
    if pending:
        context.log.info(
            "Loading %d of %d new export file(s), %s to %s",
            len(pending),
            waiting,
            pending[0].name,
            pending[-1].name,
        )
        if waiting > len(pending):
            context.log.info(
                "Outside prod a run loads the newest %d files; %d wait",
                _constants.NON_PROD_MAX_FILES,
                waiting - len(pending),
            )
        return
    newest = listing.exports[-1].name if listing.exports else "none"
    message = "No new Kyra export files in s3://%s; the newest is %s"
    # The production feed lands hourly, so nothing new is worth a warning.
    # The staging feed arrives in irregular batches.
    log = context.log.warning if feed.checked else context.log.info
    log(message, feed.bucket, newest)


def _load(
    context: dagster.AssetExecutionContext,
    client: _snowflake.KyraSnowflakeClient,
    feed: _constants.Feed,
    s3_client: Any,
    pending: Sequence[_exports.ExportFile],
) -> tuple[list[FileResult], ColumnChanges]:
    """Every pending file copied in, one batch per COPY."""
    results: list[FileResult] = []
    added: list[str] = []
    missing: list[str] = []
    for batch in _batches(pending):
        readable, headers, unreadable = _read_headers(s3_client, feed, batch)
        batch_results = list(unreadable)
        if readable:
            changes = _sync_columns(client, feed, headers, context)
            added.extend(changes.added)
            missing = changes.missing
            batch_results += _load_batch(client, feed, readable)
        _log_batch(context, feed, batch_results)
        results.extend(batch_results)
    return results, ColumnChanges(added=added, missing=missing)


def _read_headers(
    s3_client: Any,
    feed: _constants.Feed,
    batch: Sequence[_exports.ExportFile],
) -> tuple[list[_exports.ExportFile], list[list[str]], list[FileResult]]:
    """Each file's header. A file without one fails alone, not the batch."""
    readable, headers, unreadable = [], [], []
    for export in batch:
        try:
            if export.size == 0:
                # A ranged GET of an empty object fails with InvalidRange.
                raise ValueError(
                    f"Empty file: s3://{feed.bucket}/{export.key}"
                )
            headers.append(
                _exports.read_header(s3_client, feed.bucket, export.key)
            )
            readable.append(export)
        except (ValueError, csv.Error) as error:
            unreadable.append(
                FileResult(
                    export.name, _HEADER_UNREADABLE, 0, 0, 0, str(error)
                )
            )
    return readable, headers, unreadable


def _sync_columns(
    client: _snowflake.KyraSnowflakeClient,
    feed: _constants.Feed,
    headers: Sequence[Sequence[str]],
    context: dagster.AssetExecutionContext,
) -> ColumnChanges:
    """The table's columns brought up to date with the batch's headers.

    COPY drops a file column the table lacks, so new ones are added first.
    """
    file_columns = _exports.union_columns(headers)
    table_columns = _table_columns(client, feed.schema, feed.table)
    data_columns = table_columns - _LOAD_COLUMNS
    added = [c for c in file_columns if c not in table_columns]
    for column in added:
        _add_column(client, feed, column)
    if added and data_columns:
        context.log.warning(
            "Kyra added %d column(s); added to %s: %s",
            len(added),
            feed.table,
            added,
        )
    elif added:
        context.log.info(
            "Created %d columns on the empty %s", len(added), feed.table
        )
    missing = sorted(data_columns - set(file_columns))
    if missing:
        # Expected for columns that Kyra renamed or dropped.
        context.log.info(
            "%d column(s) absent from these files load as NULL: %s",
            len(missing),
            missing,
        )
    return ColumnChanges(added=added, missing=missing)


def _copy_columns(
    client: _snowflake.KyraSnowflakeClient,
    feed: _constants.Feed,
    context: dagster.AssetExecutionContext,
) -> None:
    """Adds each columns_from column that the table lacks, as an empty column.

    It also runs when no new files arrive.
    """
    if feed.columns_from is None:
        return
    schema, table = feed.columns_from
    source = _table_columns(client, schema, table) - _LOAD_COLUMNS
    if not source:
        context.log.warning(
            "Copied no columns: %s.%s has none or is not visible",
            schema,
            table,
        )
        return
    copied = sorted(source - _table_columns(client, feed.schema, feed.table))
    for column in copied:
        _add_column(client, feed, column)
    if copied:
        context.log.info(
            "Added %d empty column(s) that %s.%s has to %s: %s",
            len(copied),
            schema,
            table,
            feed.table,
            copied,
        )


def _table_columns(
    client: _snowflake.KyraSnowflakeClient, schema: str, table: str
) -> set[str]:
    """A table's column names. The set is empty if the table does not exist."""
    rows = client.execute_domain_script(
        "select_table_columns", {"schema_name": schema, "table_name": table}
    )
    return {str(_values(row)[0]).upper() for row in rows}


def _add_column(
    client: _snowflake.KyraSnowflakeClient, feed: _constants.Feed, column: str
) -> None:
    client.execute_domain_script(
        "add_column",
        {
            "table_name": feed.table,
            "column_name": utils.quote_snowflake_identifier(column),
        },
    )


def _load_batch(
    client: _snowflake.KyraSnowflakeClient,
    feed: _constants.Feed,
    batch: Sequence[_exports.ExportFile],
) -> list[FileResult]:
    """The batch copied into the table, with each file's result."""
    client.execute_domain_script(
        "load_files",
        {
            "table_name": feed.table,
            "stage_name": _constants.STAGE_NAME,
            "file_format_name": _constants.FILE_FORMAT_NAME,
            "file_list": _sql_list(e.name for e in batch),
        },
    )
    rows = client.execute_domain_script("select_copy_results")
    copied = {r.file_name: r for r in map(_file_result, rows)}
    # COPY skips a file its load history has as loaded. This one has no rows
    # in the table, so the run fails for a person to reconcile the two.
    skipped = (
        "COPY skipped it as loaded before. The table has no rows from it."
    )
    return [
        copied.get(
            e.name, FileResult(e.name, _NOT_IN_COPY_RESULT, 0, 0, 0, skipped)
        )
        for e in batch
    ]


def _log_batch(
    context: dagster.AssetExecutionContext,
    feed: _constants.Feed,
    results: Sequence[FileResult],
) -> None:
    """One line per file: the COPY result, then the rows it added."""
    for result in results:
        context.log.info("COPY result for %s: %s", result.file_name, result)
        if result.status == _LOADED:
            context.log.info(
                "Loaded %d rows from s3://%s/%s/%s into %s",
                result.rows_loaded,
                feed.bucket,
                _constants.EXPORT_PREFIX,
                result.file_name,
                _target(feed),
            )
        else:
            context.log.error(
                "Did not load s3://%s/%s/%s (%s): %s",
                feed.bucket,
                _constants.EXPORT_PREFIX,
                result.file_name,
                result.status,
                result.first_error,
            )


def _check_results(
    listing: _exports.Listing,
    listed_at: datetime.datetime,
    row_counts: dict[str, int],
    results: Sequence[FileResult],
) -> list[dagster.AssetCheckResult]:
    counts = row_counts | {
        r.file_name: r.rows_loaded for r in results if r.status == _LOADED
    }
    # By the name's time, as S3 can drop a snapshot the table still holds.
    # By name alone, a daily file sorts after that day's hourly ones.
    timed = {n: t for n in counts if (t := _exports.export_time(n))}
    newest = [
        counts[n]
        for n in sorted(timed, key=lambda n: (timed[n], n), reverse=True)
    ]
    return [_freshness_check(listing, listed_at), _row_count_check(newest)]


def _freshness_check(
    listing: _exports.Listing, listed_at: datetime.datetime
) -> dagster.AssetCheckResult:
    """Whether Kyra's newest export was recent when the bucket was listed.

    Not the time after the load, which can take hours on a backfill.
    """
    # The newest by name time: a re-uploaded old file must not count.
    newest = listing.exports[-1].last_modified if listing.exports else None
    hours = (
        (listed_at - newest).total_seconds() / 3600
        if newest is not None
        else None
    )
    return dagster.AssetCheckResult(
        check_name=_FRESHNESS_CHECK,
        passed=hours is not None and hours <= _constants.MAX_HOURS_STALE,
        severity=dagster.AssetCheckSeverity.ERROR,
        metadata={
            "hours_since_newest_export": (
                round(hours, 1) if hours is not None else -1
            ),
            "max_hours_stale": _constants.MAX_HOURS_STALE,
        },
    )


def _row_count_check(counts: Sequence[int]) -> dagster.AssetCheckResult:
    """Whether the newest snapshot is about as big as the one before it."""
    latest, previous = (list(counts) + [0, 0])[:2]
    ratio = latest / previous if previous else 1.0
    return dagster.AssetCheckResult(
        check_name=_ROW_COUNT_CHECK,
        passed=ratio >= _constants.MIN_ROW_RATIO,
        severity=dagster.AssetCheckSeverity.WARN,
        metadata={
            "latest_rows": latest,
            "previous_rows": previous,
            "ratio": round(ratio, 3),
        },
    )


def _metadata(
    listing: _exports.Listing,
    pending: Sequence[_exports.ExportFile],
    results: Sequence[FileResult],
    changes: ColumnChanges,
) -> dict[str, Any]:
    loaded = [r for r in results if r.status == _LOADED]
    # Not the max name: a daily file's name sorts after that day's hourly ones.
    loaded_names = {r.file_name for r in loaded}
    latest = [e.name for e in pending if e.name in loaded_names]
    return {
        "files_in_s3": len(listing.exports),
        "files_attempted": len(pending),
        "files_loaded": len(loaded),
        "files_failed": len(results) - len(loaded),
        "rows_loaded": sum(r.rows_loaded for r in loaded),
        "latest_file": latest[-1] if latest else "",
        "columns_added": dagster.MetadataValue.json(changes.added),
        "columns_missing": dagster.MetadataValue.json(changes.missing),
    }


def _batches(
    files: Sequence[_exports.ExportFile],
) -> list[Sequence[_exports.ExportFile]]:
    size = _constants.COPY_BATCH_SIZE
    return [files[i : i + size] for i in range(0, len(files), size)]


def _file_result(row: dict[Any, Any] | tuple[Any, ...]) -> FileResult:
    name, status, parsed, loaded, errors, first_error = _values(row)
    return FileResult(
        file_name=str(name),
        status=str(status),
        rows_parsed=int(parsed or 0),
        rows_loaded=int(loaded or 0),
        errors_seen=int(errors or 0),
        first_error=first_error,
    )


def _sql_list(names: Iterable[str]) -> str:
    return ", ".join(f"'{utils.escape_sql_literal(n)}'" for n in names)


def _as_utc(time: datetime.datetime | None) -> datetime.datetime | None:
    """Snowflake gives a file's S3 time in UTC, without a zone."""
    return time.replace(tzinfo=datetime.timezone.utc) if time else None


def _values(row: dict[Any, Any] | tuple[Any, ...]) -> tuple[Any, ...]:
    """One result row as a positional tuple (see frontrow_ingestion)."""
    return tuple(row.values()) if isinstance(row, dict) else tuple(row)


def _target(feed: _constants.Feed) -> str:
    """The table's full name, for logs a support engineer can query."""
    database = dagster.EnvVar("SNOWFLAKE_DATABASE").get_value()
    return f"{database}.{feed.schema}.{feed.table}"


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _is_prod() -> bool:
    return env_id.environment == env_id.Environment.PROD


ASSETS: Final = [build_ingest_asset(feed) for feed in _constants.FEEDS]
