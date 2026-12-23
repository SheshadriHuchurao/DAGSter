"""The manifest: one row per delivery and its status."""

import enum
import logging
import types
from collections.abc import Mapping, Sequence
from typing import Any, Final, NamedTuple, Optional

import dagster_snowflake
from dagster_aws import s3

from sharkninja.common import division
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.third_party_logistics.assets import _sftp_family
from sharkninja.vendor_email import _constants, _loading, _snowflake, _storage

DATA_SET: Final = division.PartitionedDataSetDef(
    domain_name=_constants.DOMAIN, raw_data_set_name="manifest"
)


class Status(enum.StrEnum):
    """The stage that a delivery reached."""

    LANDED = "LANDED"
    LOADED = "LOADED"
    QUARANTINED = "QUARANTINED"
    FAILED = "FAILED"


class RowCounts(NamedTuple):
    """Rows per delivery key, where known."""

    # Rows loaded, or parsed on a day replay.
    loaded: Mapping[str, int]
    # Rows that one delivery's replace removed.
    deleted: Mapping[str, int] = types.MappingProxyType({})


class Entry(NamedTuple):
    """One write to a delivery's manifest row."""

    delivery: _storage.Delivery
    status: Status
    # The Dagster run writing it.
    run_id: str
    # Why, for a quarantine or failure.
    reason: str = ""
    # Where its untouched bytes are.
    raw_s3_uri: str = ""
    # Rows loaded, or parsed on a day replay.
    rows_loaded: Optional[int] = None
    # Rows that one delivery's replace removed.
    rows_deleted: Optional[int] = None
    # Feeds that all claimed it.
    candidates: tuple[str, ...] = ()


def ensure(client: sn_snowflake.BaseClient) -> None:
    """Bounds the session's lock wait, then selects the schema and creates
    the manifest if absent."""
    # First, so a write behind another run's lock fails and retries
    # instead of waiting Snowflake's default 12 hours.
    client.execute_domain_script(_loading.LOCK_TIMEOUT_SCRIPT)
    client.create_and_set_schema()
    client.execute_domain_script("create_table_manifest")


def record(client: sn_snowflake.BaseClient, entry: Entry) -> None:
    """Inserts a delivery's row, or updates it by the MERGE's rules."""
    client.execute_domain_script("merge_manifest_row", fields(entry))


def record_alone(
    snowflake: dagster_snowflake.SnowflakeResource,
    s3_resource: s3.S3Resource,
    logger: logging.Logger,
    entry: Entry,
) -> None:
    """Records one write on a connection of its own, creating the
    manifest first if absent."""
    with snowflake.get_connection() as connection:
        client = _snowflake.Client(logger, s3_resource, DATA_SET, connection)
        ensure(client)
        record(client, entry)


def record_all(
    client: sn_snowflake.BaseClient,
    deliveries: Sequence[_storage.Delivery],
    status: Status,
    run_id: str,
    rows: RowCounts,
) -> None:
    """Records one status for several deliveries, with rows loaded and
    deleted per key where known."""
    for delivery in deliveries:
        record(
            client,
            Entry(
                delivery,
                status,
                run_id,
                rows_loaded=rows.loaded.get(delivery.key),
                rows_deleted=rows.deleted.get(delivery.key),
            ),
        )


def fields(entry: Entry) -> dict[str, str]:
    """`merge_manifest_row.sql`'s fields, each a SQL literal or NULL."""
    delivery = entry.delivery
    # Counts belong to a load. No other write has rows in the table.
    loaded = entry.status == Status.LOADED
    feed_id = (
        None
        if delivery.feed_id == _constants.QUARANTINE_FEED_ID
        else delivery.feed_id
    )
    return {
        "attachment_key": _literal(delivery.key),
        "feed_id": _literal(feed_id),
        "status": _literal(str(entry.status)),
        "status_reason": _literal(entry.reason or None),
        "candidate_feeds": _literal(",".join(entry.candidates) or None),
        "graph_message_id": _literal(delivery.message_id),
        "internet_message_id": _literal(delivery.internet_message_id or None),
        "attachment_id": _literal(delivery.attachment_id),
        "attachment_name": _literal(delivery.file_name),
        "sender": _literal(delivery.sender or None),
        "matched_alias": _literal(delivery.alias or None),
        "received_at": _literal(delivery.received_at.isoformat()),
        "received_date": _literal(delivery.received_date),
        # A digest marks a fetch, so a fetched empty file records size 0.
        "size_bytes": _number(
            delivery.size_bytes if delivery.content_sha256 else None
        ),
        "content_sha256": _literal(delivery.content_sha256 or None),
        "raw_s3_uri": _literal(entry.raw_s3_uri or None),
        "rows_loaded": _number(entry.rows_loaded if loaded else None),
        "rows_deleted": _number(entry.rows_deleted if loaded else None),
        "dagster_run_id": _literal(entry.run_id),
    }


def quarantined_count(
    client: sn_snowflake.BaseClient, lookback_days: int
) -> int:
    """Deliveries still quarantined within the lookback window."""
    value = _first(
        client.execute_domain_script(
            "count_quarantined", {"lookback_days": str(int(lookback_days))}
        )
    )
    return int(value or 0)


def _literal(value: Optional[str]) -> str:
    """A string as an escaped Snowflake literal, or NULL."""
    return "NULL" if value is None else _sftp_family.sql_literals([value])


def _number(value: Optional[int]) -> str:
    """An integer as SQL, or NULL."""
    return "NULL" if value is None else str(int(value))


def row_values(row: Any) -> list[Any]:
    """A result row's values, whichever cursor shape returned it."""
    return list(row.values()) if isinstance(row, dict) else list(row)


def _first(rows: Sequence[Any]) -> Any:
    """The first value of the first row, or None."""
    for row in rows:
        values = row_values(row)
        if values:
            return values[0]
    return None
