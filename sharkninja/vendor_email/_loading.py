"""Replacing one delivery's rows, or one day's, in a feed's table, in one
transaction. It commits only when every parsed row loads."""

import pathlib
from collections.abc import Sequence
from typing import Final

import dagster
from sharkninja.common import utils
from sharkninja.third_party_logistics.assets import _sftp_family
from sharkninja.vendor_email import _feeds, _parsing, _snowflake, _storage

SOURCE: Final = "dagster"
LOCK_TIMEOUT_SCRIPT: Final = "set_lock_timeout"


def delivery_scope(delivery: _storage.Delivery) -> list[str]:
    """The rows one delivery loaded. The date lets the DELETE prune."""
    return [
        _sftp_family.name_in_sql("_feed_id", [delivery.feed_id]),
        _sftp_family.name_in_sql("_received_date", [delivery.received_date]),
        _sftp_family.name_in_sql("_source", [SOURCE]),
        _sftp_family.name_in_sql("_attachment_key", [delivery.key]),
    ]


def day_scope(feed: _feeds.Feed, date: str, keys: Sequence[str]) -> list[str]:
    """The rows that this pipeline loaded on one date under the `keys` a
    replay reloads. A delivery that the replay did not list keeps its rows."""
    return [
        _sftp_family.name_in_sql("_feed_id", [feed.feed_id]),
        _sftp_family.name_in_sql("_received_date", [date]),
        _sftp_family.name_in_sql("_source", [SOURCE]),
        _sftp_family.name_in_sql("_attachment_key", keys),
    ]


def write_parsed(
    parsed: _parsing.Parsed,
    delivery: _storage.Delivery,
    destination: pathlib.Path,
) -> pathlib.Path:
    """One parsed file as a deterministic gzipped CSV, its rows stamped
    with the delivery's metadata columns."""
    frame = parsed.frame.assign(
        _feed_id=delivery.feed_id,
        _attachment_key=delivery.key,
        _attachment_name=delivery.file_name,
        _sheet_name=parsed.sheet,
        _message_id=delivery.internet_message_id or None,
        _sender=delivery.sender or None,
        _received_at=delivery.received_at.isoformat(),
        _received_date=delivery.received_date,
        _content_sha256=delivery.content_sha256 or None,
        _source=SOURCE,
    )
    expanded = utils.write_data_frame_to_csv(frame, destination)
    gzipped = utils.gzip_file_deterministically(expanded)
    # A day replay keeps every gzip until the load, so not the CSV as well.
    expanded.unlink()
    return gzipped


def load(
    table_load: _sftp_family.TableLoad,
    feed: _feeds.Feed,
    scope: Sequence[str],
    files: Sequence[_sftp_family.ReplacingFile],
    parsed_rows: int,
) -> dagster.MaterializeResult:
    """The scope's rows replaced by `files` in one transaction.

    Raises:
        dagster.Failure: The COPYs did not load `parsed_rows`; rolled back.
    """
    context, client = table_load.context, table_load.client
    data_set = feed.data_set_def
    # First, so the table setup also waits at most this long for a lock.
    client.execute_domain_script(LOCK_TIMEOUT_SCRIPT)
    client.create_table_declare_schema()
    conditions = tuple(scope)
    replacement = _sftp_family.Replacement(
        columns=[
            *(column.name for column in feed.columns),
            *_feeds.METADATA_COLUMNS,
        ],
        file_name_column=_feeds.FILE_NAME_COLUMN,
        scope=lambda _context, _file_names: conditions,
    )
    names = [file.file_name for file in files]
    replaced = _sftp_family.Replaced(
        _sftp_family.destination_table(client, data_set),
        names,
        [
            _sftp_family.s3_uri(file.object_def, _snowflake.Client.bucket)
            for file in files
        ],
        _sftp_family.scope_sql(replacement, context, names),
    )
    replaced.log_start(context)
    # Left open, so that a wrong row count rolls back before a commit.
    results = _sftp_family.run_in_transaction(
        table_load,
        [
            (
                _sftp_family.DELETE_SCRIPT,
                {
                    "table_name": str(data_set.data_set_name),
                    "scope": replaced.scope,
                },
            ),
            *[
                (
                    _sftp_family.COPY_SCRIPT,
                    _sftp_family.copy_fields(data_set, replacement, file),
                )
                for file in files
            ],
        ],
    )
    loaded = sum(map(_sftp_family.rows_loaded, results[1:]))
    if loaded != parsed_rows:
        table_load.connection.rollback()
        raise dagster.Failure(
            f"{replaced.table}: the COPY loaded {loaded} row(s) but "
            f"{parsed_rows} were parsed, so the replace was rolled back "
            "and nothing changed.",
            allow_retries=False,
        )
    _sftp_family.run_in_transaction(
        table_load, [(_sftp_family.COMMIT_SCRIPT, {})]
    )
    return dagster.MaterializeResult(
        metadata=replaced.metadata(
            context, _sftp_family.rows_deleted(results[0]), loaded
        )
    )
