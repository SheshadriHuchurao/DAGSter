"""The fetch and table assets of each feed. They hand over through S3, so
a retry resumes at the failed step and a day replays without mail."""

import collections
import hashlib
import logging
import pathlib
import tempfile
from collections.abc import Sequence
from typing import Final, NamedTuple, NoReturn, cast

import dagster_snowflake
import requests
from dagster_aws import s3
from snowflake.connector import errors as snowflake_errors

import dagster
from sharkninja.common import constants, division
from sharkninja.seko import email
from sharkninja.third_party_logistics.assets import _sftp_family
from sharkninja.vendor_email import (
    _constants,
    _feeds,
    _graph,
    _loading,
    _manifest,
    _parsing,
    _snowflake,
    _storage,
)

# What Graph answers for an attachment it cannot serve, whether it is gone
# or has no bytes (`$value` on a reference attachment): no retry helps.
PERMANENT_FETCH_STATUSES: Final = frozenset({404, 405})
COLUMNS_CHECK: Final = "columns_are_declared"
READABLE_CHECK: Final = "cells_are_readable"
ROWS_CHECK: Final = "rows_fit_the_header"
XLS_LIMIT_CHECK: Final = "xls_rows_not_cut"
LAST_UPDATED: Final = "dagster/last_updated_timestamp"


class AssetNames(NamedTuple):
    """The two asset names of one feed."""

    raw_in_s3: str
    table: str


class Staged(NamedTuple):
    """What a table run parsed and uploaded, ready to load."""

    # One per parsed file, in load order.
    files: list[_sftp_family.ReplacingFile]
    # Rows parsed per delivery key.
    rows: dict[str, int]
    # Headers that no declared column takes, across files.
    undeclared: tuple[str, ...]
    # Optional declared headers that some file lacked.
    absent: tuple[str, ...]
    # Cells loaded as NULL, per column.
    unreadable: dict[str, int]
    # Each delivery whose content was refused, and why.
    rejected: tuple[tuple[_storage.Delivery, dagster.Failure], ...] = ()
    # Rows with more fields than their header, not loaded.
    skipped_rows: int = 0
    # Names of the files that filled the .xls row limit.
    truncated_files: tuple[str, ...] = ()


def asset_names(feed: _feeds.Feed) -> AssetNames:
    """The feed's asset names."""
    return AssetNames(f"{feed.feed_id}_raw_in_s3", f"{feed.feed_id}_table")


def build_feed_assets(feed: _feeds.Feed) -> list[dagster.AssetsDefinition]:
    """A feed's raw and table assets, in dependency order."""
    names = asset_names(feed)

    @dagster.asset(
        name=names.raw_in_s3,
        compute_kind=constants.S3,
        partitions_def=_constants.PARTITIONS,
        pool=_constants.GRAPH_POOL,
        retry_policy=_constants.FETCH_RETRY_POLICY,
        description=(
            f"Each {feed.vendor} {feed.description} attachment, untouched, "
            "in S3 beside a JSON record of its delivery."
        ),
    )
    def raw_in_s3(
        context: dagster.AssetExecutionContext,
        vendor_email_reader: _graph.MailReader,
        new_s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.MaterializeResult:
        """Each delivery's untouched attachment and its record, in S3."""
        if not _storage.is_tagged(context.run.tags):
            context.log.info(
                "No delivery tags: %s %s is replayed from S3",
                feed.feed_id,
                context.partition_key,
            )
            return dagster.MaterializeResult(metadata={"mode": "replay"})
        delivery = _storage.delivery_from_tags(feed.feed_id, context.run.tags)
        require_partition(context, delivery)
        try:
            landed = land(
                vendor_email_reader,
                new_s3_resource,
                feed.raw_data_set_def,
                delivery,
                context.log,
            )
        except Exception as error:
            # The last retry records too, so the delivery is not left
            # without a manifest row.
            if (
                not getattr(error, "allow_retries", True)
                or context.retry_number
                >= _constants.FETCH_RETRY_POLICY.max_retries
            ):
                try:
                    _manifest.record_alone(
                        snowflake,
                        new_s3_resource,
                        context.log,
                        _manifest.Entry(
                            delivery,
                            _manifest.Status.FAILED,
                            context.run_id,
                            reason=getattr(error, "description", None)
                            or str(error),
                        ),
                    )
                except snowflake_errors.Error:
                    # The fetch's own error is the one to raise.
                    context.log.exception("Could not record the failed fetch")
            raise
        uri = _storage.s3_uri(
            _storage.raw_object(feed.raw_data_set_def, landed)
        )
        _manifest.record_alone(
            snowflake,
            new_s3_resource,
            context.log,
            _manifest.Entry(
                landed,
                _manifest.Status.LANDED,
                context.run_id,
                raw_s3_uri=uri,
            ),
        )
        return dagster.MaterializeResult(
            metadata={
                "mode": "delivery",
                "delivery_key": landed.key,
                "s3_uri": uri,
                "size_bytes": landed.size_bytes,
                "content_sha256": landed.content_sha256,
            }
        )

    @dagster.asset(
        name=names.table,
        compute_kind=constants.SNOWFLAKE,
        partitions_def=_constants.PARTITIONS,
        deps=[raw_in_s3],
        pool=feed.table_pool,
        retry_policy=_constants.LOAD_RETRY_POLICY,
        check_specs=[
            dagster.AssetCheckSpec(
                COLUMNS_CHECK,
                asset=names.table,
                blocking=False,
                description=(
                    "Warns when a delivery has a header that the feed does "
                    "not declare. Its values do not load until a column "
                    "is added."
                ),
            ),
            dagster.AssetCheckSpec(
                READABLE_CHECK,
                asset=names.table,
                blocking=False,
                description=(
                    "Warns when a cell that is not of its column's type "
                    "loads as NULL. Above "
                    f"{_constants.UNREADABLE_ERROR_RATIO:.0%} of a column, "
                    "it is an error."
                ),
            ),
            dagster.AssetCheckSpec(
                ROWS_CHECK,
                asset=names.table,
                blocking=False,
                description=(
                    "Warns when a CSV row had more fields than its header "
                    "and was skipped. The run log names each file and row."
                ),
            ),
            dagster.AssetCheckSpec(
                XLS_LIMIT_CHECK,
                asset=names.table,
                blocking=False,
                description=(
                    "Warns when an .xls sheet filled its 65,536-row limit "
                    "so rows may be cut."
                ),
            ),
        ],
        description=(
            f"Every {feed.vendor} {feed.description} row, "
            f"in VENDOR_EMAIL.{feed.feed_id.upper()}."
        ),
    )
    def table(
        context: dagster.AssetExecutionContext,
        new_s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.MaterializeResult:
        """Every row of the feed's deliveries, one delivery's rows
        replaced per run, or one day's on a replay."""
        listing = deliveries_for(context, feed, new_s3_resource)
        with (
            snowflake.get_connection() as connection,
            tempfile.TemporaryDirectory() as scratch,
        ):
            manifest = _snowflake.Client(
                context.log, new_s3_resource, _manifest.DATA_SET, connection
            )
            # Once per step, before the load, so both outcomes can record.
            _manifest.ensure(manifest)
            try:
                staged = stage(
                    context,
                    feed,
                    listing.deliveries,
                    new_s3_resource,
                    pathlib.Path(scratch),
                )
            except Exception as error:
                _record_rolled_back(
                    manifest, listing.deliveries, context, error
                )
                raise
            deliveries = _accepted(context, feed, manifest, listing, staged)
            parsed_rows = sum(staged.rows.values())
            try:
                result = _loading.load(
                    _sftp_family.TableLoad(
                        context,
                        _snowflake.Client(
                            context.log,
                            new_s3_resource,
                            feed.data_set_def,
                            connection,
                        ),
                        connection,
                        None,
                        None,
                    ),
                    feed,
                    replaced_scope(context, feed, deliveries),
                    staged.files,
                    parsed_rows,
                )
            except Exception as error:
                _record_rolled_back(manifest, deliveries, context, error)
                raise
            _manifest.record_all(
                manifest,
                deliveries,
                _manifest.Status.LOADED,
                context.run_id,
                loaded_rows(context, deliveries, staged, result),
            )
        metadata = {
            **dict(result.metadata or {}),
            "deliveries": len(deliveries),
            "undeclared_columns": list(staged.undeclared),
            "absent_columns": list(staged.absent),
            "unreadable_cells": dict(staged.unreadable),
            "skipped_rows": staged.skipped_rows,
            "xls_row_limit_files": len(staged.truncated_files),
            # Read by the freshness check: what is fresh is the mail, not
            # the run, which may be a late replay, and only mail that
            # loaded rows.
            LAST_UPDATED: dagster.MetadataValue.timestamp(
                freshness_stamp(
                    context, [d for d in deliveries if staged.rows.get(d.key)]
                )
            ),
        }
        if staged.rejected or listing.unreadable:
            # The other deliveries' rows committed, so the table changed
            # even though the run fails.
            context.log_event(
                dagster.AssetMaterialization(
                    asset_key=context.asset_key,
                    partition=context.partition_key,
                    metadata=metadata,
                )
            )
            _reject_skipped(context, feed, listing, staged, loaded=True)
        return dagster.MaterializeResult(
            metadata=metadata,
            check_results=[
                columns_check(staged),
                readable_check(staged),
                rows_check(staged),
                xls_limit_check(staged),
            ],
        )

    return [raw_in_s3, table]


def land(
    reader: _graph.MailReader,
    s3_resource: s3.S3Resource,
    data_set_def: division.PartitionedDataSetDef,
    delivery: _storage.Delivery,
    logger: logging.Logger,
) -> _storage.Delivery:
    """Fetches one attachment and writes it, then its record, to S3. The
    bytes go first, so a replay never finds a record without its file.

    Returns:
        The delivery with its content digest and size filled in.

    Raises:
        dagster.Failure: Without retries, when Graph cannot serve the file.
    """
    with tempfile.TemporaryDirectory() as scratch:
        workdir = pathlib.Path(scratch)
        try:
            # Size first: mail deleted after a full download keeps its bytes.
            expected = reader.attachment_size(
                delivery.message_id, delivery.attachment_id, logger
            )
            path = reader.download_attachment(
                delivery.message_id,
                email.Attachment(
                    identifier=delivery.attachment_id,
                    name=delivery.attachment_name,
                    size=0,
                ),
                workdir / "attachment",
                logger,
            )
        except dagster.Failure as error:
            # SEKO fails this way only on the content. Token and network
            # faults raise other types, so they are still retried.
            raise _parsing.reject(error.description or str(error)) from error
        except requests.HTTPError as error:
            status = getattr(error.response, "status_code", None)
            if status not in PERMANENT_FETCH_STATUSES:
                raise
            raise _parsing.reject(
                f"Microsoft Graph answered HTTP {status} for attachment "
                f"{delivery.file_name!r} of message {delivery.message_id}: "
                "it is gone, or has no bytes to fetch, such as a reference "
                "attachment. No retry can fetch it."
            ) from error
        if (
            path.stat().st_size
            < expected - _constants.DOWNLOAD_SIZE_SLACK_BYTES
        ):
            # A plain error, so the fetch's retry policy downloads it again.
            raise OSError(
                f"Downloaded {path.stat().st_size} bytes of "
                f"{delivery.file_name!r} but "
                f"Microsoft Graph reports {expected}; the download was cut "
                "off."
            )
        with path.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        landed = delivery._replace(
            content_sha256=digest, size_bytes=path.stat().st_size
        )
        record = workdir / _storage.SIDECAR_NAME
        record.write_text(landed.to_json(), encoding="utf-8")
        _storage.upload(
            s3_resource, _storage.raw_object(data_set_def, landed), path
        )
        _storage.upload(
            s3_resource, _storage.sidecar_object(data_set_def, landed), record
        )
    logger.info(
        "Landed %r (%d bytes) for %s as delivery %s: from %s to %s, "
        "received %s, now at %s",
        landed.file_name,
        landed.size_bytes,
        landed.feed_id,
        landed.key,
        landed.sender,
        landed.alias or "no alias",
        landed.received_at.isoformat(),
        _storage.s3_uri(_storage.raw_object(data_set_def, landed)),
    )
    return landed


def require_partition(
    context: dagster.AssetExecutionContext, delivery: _storage.Delivery
) -> None:
    """Fails unless the run's partition is the delivery's received date.

    Raises:
        dagster.Failure: A hand-launched run picked the wrong day.
    """
    if delivery.received_date != context.partition_key:
        raise _parsing.reject(
            f"The delivery was received on {delivery.received_date} but the "
            f"run is for partition {context.partition_key}; relaunch it for "
            "its received date."
        )


def deliveries_for(
    context: dagster.AssetExecutionContext,
    feed: _feeds.Feed,
    s3_resource: s3.S3Resource,
) -> _storage.DayListing:
    """The delivery a run's tags name, or every delivery of its day.

    Raises:
        dagster.Failure: A replayed day has nothing in S3 to load.
    """
    if _storage.is_tagged(context.run.tags):
        delivery = _storage.delivery_from_tags(feed.feed_id, context.run.tags)
        require_partition(context, delivery)
        return _storage.DayListing(
            [
                _storage.read_sidecar(
                    s3_resource, feed.raw_data_set_def, delivery
                )
            ],
            (),
        )
    found = _storage.day_deliveries(
        s3_resource, feed.raw_data_set_def, context.partition_key, feed.feed_id
    )
    if not found.deliveries and not found.unreadable:
        raise _parsing.reject(
            f"Nothing for {feed.feed_id} was landed on {context.partition_key}. "
            "Replaying an empty day would only delete its rows, so nothing "
            "was changed."
        )
    return found


def stage(
    context: dagster.AssetExecutionContext,
    feed: _feeds.Feed,
    deliveries: Sequence[_storage.Delivery],
    s3_resource: s3.S3Resource,
    scratch: pathlib.Path,
) -> Staged:
    """Every file of every delivery parsed, gzipped and uploaded. A refused
    delivery is set aside with its reason, so it cannot block a replay."""
    files: list[_sftp_family.ReplacingFile] = []
    parsed_files: list[_parsing.Parsed] = []
    rows: collections.Counter[str] = collections.Counter()
    rejected: list[tuple[_storage.Delivery, dagster.Failure]] = []
    for delivery in deliveries:
        try:
            pairs = _stage_delivery(
                context, feed, delivery, s3_resource, scratch / delivery.key
            )
        except dagster.Failure as error:
            # A new failure, since the caught one's traceback holds the
            # parser's frames until the day replay's load ends.
            rejected.append(
                (
                    delivery,
                    dagster.Failure(
                        error.description or str(error),
                        allow_retries=error.allow_retries,
                    ),
                )
            )
            continue
        for file, parsed in pairs:
            files.append(file)
            rows[delivery.key] += len(parsed.frame)
            # Emptied and copied, since a slice keeps the full buffers, so
            # a day replay holds one delivery's frames at a time.
            parsed_files.append(
                parsed._replace(frame=parsed.frame.iloc[:0].copy())
            )
    unreadable: collections.Counter[str] = collections.Counter()
    for parsed in parsed_files:
        unreadable.update(parsed.unreadable)
    return Staged(
        files=files,
        rows=dict(rows),
        undeclared=tuple(
            sorted(
                {key for parsed in parsed_files for key in parsed.undeclared}
            )
        ),
        absent=tuple(
            sorted({key for parsed in parsed_files for key in parsed.absent})
        ),
        unreadable=dict(unreadable),
        rejected=tuple(rejected),
        skipped_rows=sum(len(parsed.skipped_rows) for parsed in parsed_files),
        truncated_files=tuple(
            parsed.file_name for parsed in parsed_files if parsed.truncated
        ),
    )


def freshness_stamp(
    context: dagster.AssetExecutionContext,
    deliveries: Sequence[_storage.Delivery],
) -> float:
    """The newest received time this run loaded, or a newer stamp of the
    latest materialization. A replay of old mail must not turn it red."""
    newest = max(
        (delivery.received_at.timestamp() for delivery in deliveries),
        default=0.0,
    )
    event = context.instance.get_latest_materialization_event(
        context.asset_key
    )
    previous = (
        event.asset_materialization.metadata.get(LAST_UPDATED)
        if event is not None and event.asset_materialization is not None
        else None
    )
    if isinstance(previous, dagster.TimestampMetadataValue):
        return max(newest, previous.value)
    return newest


def replaced_scope(
    context: dagster.AssetExecutionContext,
    feed: _feeds.Feed,
    deliveries: Sequence[_storage.Delivery],
) -> list[str]:
    """The rows a run replaces: its one delivery's, or on a replay those of
    the deliveries it reloads. Any other delivery keeps its rows."""
    if _storage.is_tagged(context.run.tags):
        (delivery,) = deliveries
        return _loading.delivery_scope(delivery)
    return _loading.day_scope(
        feed, context.partition_key, [delivery.key for delivery in deliveries]
    )


def columns_check(staged: Staged) -> dagster.AssetCheckResult:
    """`columns_are_declared` for what this run parsed. It warns only for
    an undeclared header. An absent optional one is in the metadata."""
    return dagster.AssetCheckResult(
        check_name=COLUMNS_CHECK,
        passed=not staged.undeclared,
        severity=dagster.AssetCheckSeverity.WARN,
        description=(
            f"{len(staged.undeclared)} header(s) are not declared and were "
            f"not loaded: {list(staged.undeclared)}."
            if staged.undeclared
            else "Every header is declared."
        ),
        metadata={
            "undeclared_columns": list(staged.undeclared),
            "declared_but_absent": list(staged.absent),
        },
    )


def loaded_rows(
    context: dagster.AssetExecutionContext,
    deliveries: Sequence[_storage.Delivery],
    staged: Staged,
    result: dagster.MaterializeResult,
) -> _manifest.RowCounts:
    """Rows loaded and deleted per delivery key, for the manifest. A day
    replay has only a total delete, so no delivery gets a delete count."""
    loaded = {d.key: staged.rows.get(d.key, 0) for d in deliveries}
    if not _storage.is_tagged(context.run.tags):
        return _manifest.RowCounts(loaded)
    (delivery,) = deliveries
    deleted = (result.metadata or {})["rows_deleted"]
    return _manifest.RowCounts(loaded, {delivery.key: cast(int, deleted)})


def readable_check(staged: Staged) -> dagster.AssetCheckResult:
    """`cells_are_readable` for what this run parsed. A column's ratio is
    its unreadable cells over the rows parsed."""
    rows = sum(staged.rows.values())
    ratios = {
        column: count / rows if rows else 1.0
        for column, count in staged.unreadable.items()
    }
    worst = max(ratios.values(), default=0.0)
    return dagster.AssetCheckResult(
        check_name=READABLE_CHECK,
        passed=not staged.unreadable,
        severity=(
            dagster.AssetCheckSeverity.ERROR
            if worst > _constants.UNREADABLE_ERROR_RATIO
            else dagster.AssetCheckSeverity.WARN
        ),
        description=(
            f"Cells loaded as NULL because they were unreadable, per "
            f"column: {dict(staged.unreadable)} of {rows} row(s)."
            if staged.unreadable
            else "Every cell was readable as its column's type."
        ),
        metadata={
            "unreadable_cells": dict(staged.unreadable),
            "rows_parsed": rows,
            "worst_ratio": round(worst, 4),
            "error_ratio": _constants.UNREADABLE_ERROR_RATIO,
        },
    )


def rows_check(staged: Staged) -> dagster.AssetCheckResult:
    """`rows_fit_the_header` for what this run parsed."""
    return dagster.AssetCheckResult(
        check_name=ROWS_CHECK,
        passed=not staged.skipped_rows,
        severity=dagster.AssetCheckSeverity.WARN,
        description=(
            f"{staged.skipped_rows} row(s) had more fields than their "
            "header and did not load. The run log names each one."
            if staged.skipped_rows
            else "Every row fit its file's header."
        ),
        metadata={"skipped_rows": staged.skipped_rows},
    )


def xls_limit_check(staged: Staged) -> dagster.AssetCheckResult:
    """`xls_rows_not_cut` for what this run parsed."""
    files = list(staged.truncated_files)
    return dagster.AssetCheckResult(
        check_name=XLS_LIMIT_CHECK,
        passed=not files,
        severity=dagster.AssetCheckSeverity.WARN,
        description=(
            f"{len(files)} file(s) filled the .xls row limit, so rows "
            f"may be missing: {files}. "
            "Ask the sender for .csv or .xlsx."
            if files
            else "No .xls sheet filled its row limit."
        ),
        metadata={"xls_row_limit_files": files},
    )


def _accepted(
    context: dagster.AssetExecutionContext,
    feed: _feeds.Feed,
    manifest: _snowflake.Client,
    listing: _storage.DayListing,
    staged: Staged,
) -> list[_storage.Delivery]:
    """The deliveries staged to load, after each refused one is recorded
    FAILED. A LOADED one keeps that status: its rows stay in the table.

    Raises:
        dagster.Failure: The run's one delivery or every delivery refused.
    """
    for delivery, error in staged.rejected:
        context.log.warning(
            "%r (%s) was refused; if it loaded before, it stays LOADED and "
            "its rows are kept in the table. %s",
            delivery.file_name,
            delivery.key,
            error.description or error,
        )
        _manifest.record(
            manifest,
            _manifest.Entry(
                delivery,
                _manifest.Status.FAILED,
                context.run_id,
                reason=error.description or str(error),
            ),
        )
    if _storage.is_tagged(context.run.tags) and staged.rejected:
        raise staged.rejected[0][1]
    refused = {delivery.key for delivery, _ in staged.rejected}
    accepted = [d for d in listing.deliveries if d.key not in refused]
    if not accepted:
        _reject_skipped(context, feed, listing, staged, loaded=False)
    return accepted


def _record_rolled_back(
    manifest: _snowflake.Client,
    deliveries: Sequence[_storage.Delivery],
    context: dagster.AssetExecutionContext,
    error: Exception,
) -> None:
    """Records FAILED, with the error, for every delivery of a failed run.
    A recording fault is logged, so the caller raises the run's error."""
    reason = getattr(error, "description", None) or str(error)
    try:
        for delivery in deliveries:
            _manifest.record(
                manifest,
                _manifest.Entry(
                    delivery,
                    _manifest.Status.FAILED,
                    context.run_id,
                    reason=reason,
                ),
            )
    except snowflake_errors.Error:
        context.log.exception("Could not record the failed deliveries")


def _reject_skipped(
    context: dagster.AssetExecutionContext,
    feed: _feeds.Feed,
    listing: _storage.DayListing,
    staged: Staged,
    loaded: bool,
) -> NoReturn:
    """Fails a replay that skipped deliveries, so that the skip is seen.

    Raises:
        dagster.Failure: Always, without retries.
    """
    skipped = [
        *(
            f"{delivery.file_name!r} ({delivery.key}): "
            f"{error.description or error}"
            for delivery, error in staged.rejected
        ),
        *(
            f"record {key}/{_storage.SIDECAR_NAME} is unreadable"
            for key in listing.unreadable
        ),
    ]
    outcome = (
        "the day's other deliveries loaded"
        if loaded
        else "no delivery could be loaded, so nothing was changed"
    )
    raise _parsing.reject(
        f"{len(skipped)} {feed.feed_id} delivery(ies) on "
        f"{context.partition_key} were skipped and their rows left as "
        f"they were; {outcome}. {'; '.join(skipped)}. Fix or remove each "
        "and replay the day."
    )


def _stage_delivery(
    context: dagster.AssetExecutionContext,
    feed: _feeds.Feed,
    delivery: _storage.Delivery,
    s3_resource: s3.S3Resource,
    workdir: pathlib.Path,
) -> list[tuple[_sftp_family.ReplacingFile, _parsing.Parsed]]:
    """One delivery's raw object, read back from S3 and parsed, each
    parsed file uploaded beside the others of its feed."""
    raw_path = _storage.download(
        s3_resource,
        _storage.raw_object(feed.raw_data_set_def, delivery),
        workdir / "attachment",
    )
    try:
        parsed_files = _parsing.parse_delivery(
            raw_path,
            delivery.file_name,
            feed,
            workdir / "members",
            context.log,
        )
    finally:
        # A day replay must not hold every raw attachment on disk. S3
        # keeps the original.
        raw_path.unlink(missing_ok=True)
    staged = []
    for index, parsed in enumerate(parsed_files):
        object_def = _storage.parsed_object(
            feed.data_set_def, delivery, index, parsed.file_name
        )
        gzipped = _loading.write_parsed(
            parsed, delivery, workdir / f"{index:03d}.csv"
        )
        _storage.upload(s3_resource, object_def, gzipped)
        staged.append(
            (
                _sftp_family.ReplacingFile(
                    object_def, parsed.file_name, gzipped
                ),
                parsed,
            )
        )
    return staged
