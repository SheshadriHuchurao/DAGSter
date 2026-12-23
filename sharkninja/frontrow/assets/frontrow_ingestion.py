"""Ingestion of the FrontRow Parquet drops into Snowflake.

One asset for each feed, behind ``frontrow_setup``. See frontrow.md.
"""

import pathlib
from typing import Any, Final, NamedTuple

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import snowflake as common_snowflake

from .. import _constants

# COPY INTO reports one row per file; these are the statuses meaning data
# arrived, rather than a file skipped as already loaded or failing outright.
_LOADED_STATUSES: Final = frozenset({"LOADED", "PARTIALLY_LOADED"})

# The scope a snapshot feed prunes within: one group for the whole table.
_SNAPSHOT_SCOPE: Final = "1"

# The scope every other feed prunes within. The report date cannot serve:
# a file whose date is NULL would lose to an unrelated newer file.
_FILE_SCOPE: Final = "source_filename"

_FRESHNESS_CHECK: Final = "is_fresh"
_KEY_UNIQUENESS_CHECK: Final = "source_key_is_unique"


class _BatchCounts(NamedTuple):
    """What ``count_landing_keys`` measured before the batch was loaded.

    Attributes:
        total_rows: Every row in the landing table, this run's or not.
        distinct_keys: Distinct business keys, counted the way the loaders
            partition them so a duplicated NULL key stays visible.
        null_key_rows: Rows holding a NULL in any key column.
        run_rows: Rows this run's own ``COPY`` landed. Only the snapshot
            loader uses it; the MERGE consumes the whole table, so everything
            else measures the whole table.
    """

    total_rows: int
    distinct_keys: int
    null_key_rows: int | None
    run_rows: int


@dagster.asset(
    name="frontrow_setup",
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    description=(
        "The FRONTROW schema and the shared Parquet file format. Every feed "
        "needs both, and no feed owns either."
    ),
)
def frontrow_setup(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """The FRONTROW schema and the Parquet file format the feeds load into."""
    with snowflake.get_connection() as conn:
        _create_schema_and_file_format(
            FrontrowSnowflakeClient(logger=context.log, connection=conn)
        )


def build_ingest_asset(feed: _constants.Feed) -> dagster.AssetsDefinition:
    """The asset which produces one FrontRow feed's table.

    The asset is named for the table it materialises, so its key matches the
    Snowflake object exactly.
    """
    asset_name = feed.name
    asset_key = dagster.AssetKey([asset_name])
    check_specs = [
        dagster.AssetCheckSpec(
            name=_KEY_UNIQUENESS_CHECK,
            asset=asset_key,
            # Never blocking. A duplicate on a non-strict feed is the only
            # way this fails: the reject raises on the other conditions.
            description=(
                f"Warns when the batch just copied for {feed.name} holds "
                f"more than one row per {_key_column_names(feed)}."
            ),
        ),
        dagster.AssetCheckSpec(
            name=_FRESHNESS_CHECK,
            asset=asset_key,
            # Blocking, so a dead prefix fails the run rather than
            # leaving a failed check beside a successful materialization
            # -- the silent failure this module was rebuilt to end.
            blocking=True,
            description=(
                f"Fails when {feed.name} has not ingested a file in more "
                f"than {_constants.MAX_DAYS_STALE} days, which is what a "
                "stage pointing at a dead prefix looks like."
            ),
        ),
    ]

    @dagster.asset(
        name=asset_name,
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.SNOWFLAKE,
        deps=[frontrow_setup],
        check_specs=check_specs,
        description=feed.description,
        # A per-feed pool, so overlapping runs of one feed can be serialized:
        # the COPY, load and landing DELETE are separate autocommitted
        # statements over a shared landing table. A pool limits nothing until a
        # limit is configured on the deployment; until then the _run_id scoping
        # is what keeps concurrent runs safe.
        pool=f"frontrow_{feed.name}",
    )
    def _ingest(
        context: dagster.AssetExecutionContext,
        new_s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.MaterializeResult:
        with snowflake.get_connection() as conn:
            client = FrontrowSnowflakeClient(
                logger=context.log, connection=conn
            )
            # Idempotent, and repeated rather than left to the upstream
            # asset: deps order steps within a run but do not pull the upstream
            # in when one feed is selected from the UI or a backfill, and this
            # feed must still work on a fresh database.
            _create_schema_and_file_format(client)
            _create_tables(client, feed)

            context.log.info(f"Pointing stage {feed.stage} at {feed.prefix}")
            files_loaded, rows_loaded = _copy_into_landing(
                client, feed, new_s3_resource, context.run_id
            )
            context.log.info(
                f"Copied {rows_loaded:,} rows from {files_loaded:,} files"
            )
            # Before the count: an older version reads as a duplicate.
            _prune_superseded_landing(client, feed, context)

            # Before the load dedupes the batch and before the landing table
            # is cleared -- after either there is nothing left to measure.
            counts = _landing_key_counts(client, feed, context.run_id)
            key_check = _source_key_check(counts)
            # Logged as well as returned: if the load or the clear throws,
            # the MaterializeResult never reaches Dagster and this is the only
            # record of what the batch looked like.
            context.log.info(f"Batch key check: {key_check.metadata}")
            # Before a write and before the clear, so a bad batch stays
            # on the landing table for an operator to read.
            _reject_unloadable_batch(feed, counts)

            _load_target(client, feed, context, counts)
            _clear_landing(client, feed, context.run_id)

            check_results = [
                key_check,
                _freshness_check(client, feed, files_loaded),
            ]

        return dagster.MaterializeResult(
            metadata={
                "s3_prefix": feed.prefix,
                "stage": feed.stage,
                "files_loaded": files_loaded,
                "rows_loaded": rows_loaded,
            },
            check_results=check_results,
        )

    return _ingest


class FrontrowSnowflakeClient(common_snowflake.BaseClient):
    """Snowflake client for the FrontRow ingestion pipeline.

    No stage builder of its own: FrontRow's only departure from every other
    domain is its bucket -- the shared SFTP one, not the one
    ``DAGSTER_AWS_BUCKET`` names -- and
    ``BaseClient.create_stage_from_resource`` takes that as an argument.
    """

    @property
    def _schema_name(self) -> str:
        return _constants.FRONTROW_SCHEMA

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent.parent / "sql"


def _create_schema_and_file_format(client: FrontrowSnowflakeClient) -> None:
    """The schema and the Parquet file format every feed shares."""
    client.create_and_set_schema()
    client.execute_domain_script(
        "create_file_format",
        {"file_format_name": _constants.FILE_FORMAT_NAME},
    )


def _create_tables(
    client: FrontrowSnowflakeClient, feed: _constants.Feed
) -> None:
    """The feed's target table and its landing table, reconciled if present."""
    definitions = _key_column_definitions(feed)
    client.execute_domain_script(
        "create_table",
        {"table_name": feed.name, "key_column_definitions": definitions},
    )
    client.execute_domain_script(
        "create_landing_table",
        {
            "table_name": feed.landing_table,
            "key_column_definitions": definitions,
        },
    )


def _copy_into_landing(
    client: FrontrowSnowflakeClient,
    feed: _constants.Feed,
    new_s3_resource: s3.S3Resource,
    run_id: str,
) -> tuple[int, int]:
    """The COPY INTO result for the feed's newly arrived and restated files.

    Returns the number of files and rows the COPY loaded.
    """
    client.create_stage_from_resource(
        s3_resource=new_s3_resource,
        bucket=_constants.BUCKET,
        s3_prefix=feed.prefix,
        stage_name=feed.stage,
    )
    rows = client.execute_domain_script(
        "copy_into_landing",
        {
            "table_name": feed.landing_table,
            "stage_name": feed.stage,
            "file_format_name": _constants.FILE_FORMAT_NAME,
            "key_column_names": _key_column_names(feed),
            "key_column_sources": _key_column_sources(feed),
            "run_id": run_id,
        },
    )
    return _copy_summary(rows)


def _copy_summary(
    rows: list[dict[Any, Any] | tuple[Any, ...]],
) -> tuple[int, int]:
    """A COPY INTO result as (files loaded, rows loaded).

    Snowflake returns one row per file with its status and counts, and a
    single row saying "Copy executed with 0 files processed" when the stage
    held nothing new. Both numbers are the cheapest direct evidence a run moved
    data -- the failure this module was rebuilt to end was a job going green
    while loading nothing.
    """
    files = 0
    loaded = 0
    for row in rows:
        values = _row_values(row)
        if len(values) < 4 or str(values[1]).upper() not in _LOADED_STATUSES:
            continue
        files += 1
        try:
            loaded += int(values[3])
        except (TypeError, ValueError):
            continue
    return files, loaded


def _prune_superseded_landing(
    client: FrontrowSnowflakeClient,
    feed: _constants.Feed,
    context: dagster.AssetExecutionContext,
) -> None:
    """Removes older file versions the landing table also holds.

    Every feed runs this, scoped to one source file, or to the whole table
    for a snapshot feed.
    """
    scope_expression, scope_reference = _prune_scope(feed)
    rows = client.execute_domain_script(
        "prune_superseded_landing",
        {
            "table_name": feed.landing_table,
            "scope_expression": scope_expression,
            "scope_reference": scope_reference,
        },
    )
    pruned = _row_values(rows[0])[0] if rows else 0
    context.log.info(f"Pruned {pruned:,} superseded rows from the batch")


def _prune_scope(feed: _constants.Feed) -> tuple[str, str]:
    """The expression a version is newest within, and how to read it.

    Returns:
        The grouping expression, then the same value on the pruned row.
    """
    if feed.snapshot:
        # A snapshot restates every row, so the whole table is one scope.
        return _SNAPSHOT_SCOPE, _SNAPSHOT_SCOPE
    # One file holds one report date, so the file is the finer scope, and
    # it is never NULL. Grouping by the date loses a file whose date is.
    return _FILE_SCOPE, f"superseded.{_FILE_SCOPE}"


def _landing_key_counts(
    client: FrontrowSnowflakeClient, feed: _constants.Feed, run_id: str
) -> _BatchCounts:
    """The batch sitting in the landing table, counted before it is loaded.

    Measured before the load and before the landing table is cleared, or the
    counts mean nothing: the MERGE reduces its source to one row per key and
    matches on that key, so the target holds one row per key by construction
    and the same count there could never fail.
    """
    rows = client.execute_domain_script(
        "count_landing_keys",
        {
            "table_name": feed.landing_table,
            "key_column_names": _key_column_names(feed),
            "null_key_predicate": _null_key_predicate(feed),
            "run_id": run_id,
        },
    )
    total, distinct, null_keys, run_rows = _row_values(rows[0])
    return _BatchCounts(total, distinct, null_keys, run_rows)


def _reject_unloadable_batch(
    feed: _constants.Feed, counts: _BatchCounts
) -> None:
    """Stops a batch which the loaders would apply wrongly.

    Raises:
        dagster.Failure: The batch has a NULL key, or a duplicate key on a
            feed which declares strict_key.
    """
    faults = []
    # A renamed Parquet field resolves to NULL in silence. The delete would
    # then remove good rows of that report date.
    if counts.null_key_rows:
        faults.append(f"{counts.null_key_rows:,} rows hold a NULL key")
    surplus = counts.total_rows - counts.distinct_keys
    # The MERGE keeps one row for each key and reports nothing when it drops
    # the rest. A first duplicate on a clean grain must stop the run.
    if feed.strict_key and surplus > 0:
        faults.append(f"{surplus:,} rows duplicate a key")
    if not faults:
        return
    raise dagster.Failure(
        description=f"{feed.name} batch rejected: {' and '.join(faults)}",
        metadata={
            "rows_copied": counts.total_rows,
            "distinct_keys": counts.distinct_keys,
            "null_key_rows": counts.null_key_rows or 0,
            "surplus_rows": surplus,
            "landing_table": feed.landing_table,
        },
    )


def _source_key_check(counts: _BatchCounts) -> dagster.AssetCheckResult:
    """Whether the arriving batch holds one row per business key.

    A failure means a duplicate on a non-strict feed. The reject covers
    the rest.
    """
    # The SQL coalesces this already; belt and braces, because a NULL here
    # compares equal to nothing -- failing the check on every empty batch.
    null_keys = counts.null_key_rows or 0
    # Distinct keys are counted the way the loaders partition them, NULLs
    # grouped not skipped, so a duplicated NULL key shows up here rather than
    # being silently collapsed.
    surplus = counts.total_rows - counts.distinct_keys
    # A NULL key is a failure in its own right, not just a duplicate risk: the
    # vendor renaming a field makes its VARIANT path resolve to NULL silently
    # (a missing path is NULL, not an error), the batch still holds one row per
    # key so the surplus alone passes, and the merge then inserts a parallel
    # set of NULL-keyed rows while the real history stops growing.
    return dagster.AssetCheckResult(
        check_name=_KEY_UNIQUENESS_CHECK,
        passed=surplus <= 0 and null_keys == 0,
        severity=dagster.AssetCheckSeverity.WARN,
        metadata={
            "rows_copied": counts.total_rows,
            "distinct_keys": counts.distinct_keys,
            "null_key_rows": null_keys,
            "surplus_rows": surplus,
            "rows_copied_this_run": counts.run_rows,
        },
    )


def _freshness_check(
    client: FrontrowSnowflakeClient, feed: _constants.Feed, files_loaded: int
) -> dagster.AssetCheckResult:
    """Whether the feed's S3 prefix is still delivering files."""
    rows = client.execute_domain_script(
        "days_since_last_load",
        {
            "landing_table_name": feed.landing_table,
            "lookback_days": str(_constants.COPY_HISTORY_LOOKBACK_DAYS),
        },
    )
    days_stale = _row_values(rows[0])[0]
    # Files copied this run settle it on their own, and are the stronger
    # evidence: copy_history reports nothing for a landing table which was
    # dropped and recreated, and this check blocks, so trusting it alone would
    # fail a run which had just demonstrably ingested a file.
    fresh_enough = (
        days_stale is not None and days_stale <= _constants.MAX_DAYS_STALE
    )
    return dagster.AssetCheckResult(
        check_name=_FRESHNESS_CHECK,
        passed=files_loaded > 0 or fresh_enough,
        severity=dagster.AssetCheckSeverity.ERROR,
        metadata={
            "days_stale": days_stale if days_stale is not None else -1,
            "max_days_stale": _constants.MAX_DAYS_STALE,
            "files_loaded_this_run": files_loaded,
        },
    )


def _load_target(
    client: FrontrowSnowflakeClient,
    feed: _constants.Feed,
    context: dagster.AssetExecutionContext,
    counts: _BatchCounts,
) -> None:
    """The landed batch applied to the target the way the feed requires."""
    if not feed.snapshot:
        context.log.info(
            f"Merging into {feed.name} on {_key_column_names(feed)}"
        )
        _merge_into_target(client, feed)
        _delete_absent_rows(client, feed, context)
        return

    landing_version, target_version = _snapshot_versions(client, feed)
    if landing_version is None:
        context.log.info(
            f"No snapshot in the {feed.name} landing table; leaving the "
            "target as it is"
        )
        return
    if target_version is not None and landing_version <= target_version:
        # The target already holds this snapshot or a newer one. Reached by an
        # overlapping run which copied an older file, and by any run on a day
        # the vendor did not rewrite the snapshot at all.
        context.log.info(
            f"{feed.name} already holds a snapshot from {target_version}, "
            f"which is not older than the landed {landing_version}; leaving "
            "the target as it is"
        )
        return

    context.log.info(
        f"Overwriting {feed.name} with the snapshot from {landing_version} "
        f"({counts.total_rows:,} rows landed, {counts.run_rows:,} this run)"
    )
    _overwrite_target(client, feed)


def _merge_into_target(
    client: FrontrowSnowflakeClient, feed: _constants.Feed
) -> None:
    """The landed rows upserted onto the target's business key."""
    client.execute_domain_script(
        "merge_into_target",
        {
            "table_name": feed.name,
            "landing_table_name": feed.landing_table,
            "key_column_names": _key_column_names(feed),
            "source_key_column_names": _source_key_column_names(feed),
            "join_condition": _join_condition(feed),
            "order_by": _order_by(feed),
        },
    )


def _delete_absent_rows(
    client: FrontrowSnowflakeClient,
    feed: _constants.Feed,
    context: dagster.AssetExecutionContext,
) -> None:
    """Target rows a restatement of a reloaded date no longer carries.

    FrontRow drops rows when it restates a date. See frontrow.md.
    """
    if _constants.REPORT_DATE not in feed.key:
        # The snapshot feeds have no date to limit a delete to.
        # overwrite_target.sql replaces those tables instead.
        return
    rows = client.execute_domain_script(
        "delete_absent_rows",
        {
            "table_name": feed.name,
            "landing_table_name": feed.landing_table,
            "date_column_name": _constants.REPORT_DATE.name,
            "join_condition": _join_condition(feed),
            "null_key_predicate": _null_key_predicate(feed),
        },
    )
    deleted = _row_values(rows[0])[0] if rows else 0
    context.log.info(
        f"Deleted {deleted:,} rows from {feed.name} which the reloaded dates "
        "no longer carry"
    )


def _snapshot_versions(
    client: FrontrowSnowflakeClient, feed: _constants.Feed
) -> tuple[Any, Any]:
    """The newest snapshot in the landing table and the one the target holds.

    Either is None where the table is empty. The overwrite runs only when the
    landing side is strictly newer, which recovers a batch stranded by a dead
    run and stops an overlapping older run replacing a newer snapshot.
    """
    rows = client.execute_domain_script(
        "snapshot_versions",
        {
            "table_name": feed.name,
            "landing_table_name": feed.landing_table,
        },
    )
    landing_version, target_version = _row_values(rows[0])
    return landing_version, target_version


def _overwrite_target(
    client: FrontrowSnowflakeClient, feed: _constants.Feed
) -> None:
    """The target replaced by the newest snapshot in the landing table."""
    client.execute_domain_script(
        "overwrite_target",
        {
            "table_name": feed.name,
            "landing_table_name": feed.landing_table,
            "key_column_names": _key_column_names(feed),
            "order_by": _order_by(feed),
        },
    )


def _clear_landing(
    client: FrontrowSnowflakeClient, feed: _constants.Feed, run_id: str
) -> None:
    """A landing table cleared of this run's rows and of any stale batch."""
    client.execute_domain_script(
        "clear_landing",
        {
            "table_name": feed.landing_table,
            "run_id": run_id,
            "retention_days": str(_constants.LANDING_RETENTION_DAYS),
        },
    )


def _key_column_definitions(feed: _constants.Feed) -> str:
    return ",\n    ".join(f"{c.name} {c.sql_type}" for c in feed.key)


def _key_column_names(feed: _constants.Feed) -> str:
    return ", ".join(c.name for c in feed.key)


def _key_column_sources(feed: _constants.Feed) -> str:
    return ",\n        ".join(c.source for c in feed.key)


def _source_key_column_names(feed: _constants.Feed) -> str:
    return ", ".join(f"src.{c.name}" for c in feed.key)


def _join_condition(feed: _constants.Feed) -> str:
    """The null-safe equality the MERGE and the delete join on.

    shortcut: equal_null() is slow in an anti-join. Use ``=`` if the keys
    cannot be NULL.
    """
    return "\n    AND ".join(
        f"equal_null(tgt.{c.name}, src.{c.name})" for c in feed.key
    )


def _null_key_predicate(feed: _constants.Feed) -> str:
    return " OR ".join(f"{c.name} IS NULL" for c in feed.key)


def _order_by(feed: _constants.Feed) -> str:
    """The total ordering the loaders' per-key dedupe resolves on.

    ``hash(raw_data)`` always terminates it: rows sharing a key share a file
    and so one ``_source_modified_at``, and without a final deterministic term
    they tie on everything and the survivor could change between runs.
    """
    terms = ["_source_modified_at DESC"]
    if feed.tiebreak:
        terms.append(feed.tiebreak)
    terms.append("hash(raw_data)")
    return ", ".join(terms)


def _row_values(row: dict[Any, Any] | tuple[Any, ...]) -> tuple[Any, ...]:
    """One result row as a positional tuple.

    ``BaseClient`` reads results through ``execute_stream`` with the default
    cursor, which always yields tuples. Resolving the declared union in one
    place lets every caller index positionally without a suppression of its
    own.
    """
    return tuple(row.values()) if isinstance(row, dict) else tuple(row)


# Last in the file because it calls the factory above, which reads the
# fragment builders at definition time. The shared schema asset leads, so a
# job built from this list creates the schema and file format before any feed
# loads into them.
ASSETS: Final = [frontrow_setup] + [
    build_ingest_asset(feed) for feed in _constants.FEEDS
]
