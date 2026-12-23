"""Snowflake helper for TikTok Shop."""

import datetime
import logging
import pathlib
from typing import Any, NamedTuple, Optional, cast

from dagster_aws import s3
from snowflake.connector.connection import SnowflakeConnection

from dagster import EnvVar
from sharkninja.common import snowflake as sn_snowflake

from .constants import SCHEMA_NAME

_SQL_DIR_NAME = "sql"


class DatedMergeKeys(NamedTuple):
    """The pair identifying one row of a dated performance table."""

    unique_key: str
    date_key: str


class ActivityKeys(NamedTuple):
    """The VARIANT paths that locate an item and its day in a list table."""

    column_name: str
    id_key: str
    date_key: str


class TierGate(NamedTuple):
    """Which items are worth a nightly detail call.

    An item qualifies only when, across the scoring window, it either sold
    something (``gmv_key`` > 0) or drew real traffic (``views_key`` >
    ``min_views``). Roughly 12% of active videos clear the gate; the rest are
    left for a slower cadence rather than paid for every night.

    ``window_days`` counts days inclusive of the anchor, and the anchor is the
    *list table's* own newest day, not ``CURRENT_DATE``. TikTok settles
    analytics a day or two behind, so a window measured from today shrinks by
    however far the data lags and empties once the lag exceeds it -- and the
    gate joins rather than ranks, so an empty window selects nothing while the
    run still materialises green.
    """

    views_key: str
    gmv_key: str
    min_views: int
    window_days: int


class DetailBacklog(NamedTuple):
    """Everything needed to ask which items a detail run still owes work.

    The question spans both tables: the list table says what has been active,
    the detail table what has already been fetched and when.
    """

    list_table: str
    detail_table: str
    keys: ActivityKeys
    detail_column: str
    detail_id_key: str
    backfill_since: datetime.date
    settle_days: int
    tier: Optional["TierGate"] = None


class MessageBacklog(NamedTuple):
    """Everything needed to ask which conversations a messages run owes.

    Shares no axis with :class:`DetailBacklog`: no activity date, no settling
    period, no fetch timestamp. The only question is whether the message a
    conversation names as its newest has been stored yet, which joins a path
    in the conversation list against the message table's own ids.
    """

    list_table: str
    list_column: str
    detail_table: str
    detail_column: str


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for TikTok Shop."""

    def __init__(
        self, logger: logging.Logger, connection: SnowflakeConnection
    ) -> None:
        super().__init__(logger, connection)

    @property
    def _schema_name(self) -> str:
        return SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        this_file = pathlib.Path(__file__)
        return this_file.parent / _SQL_DIR_NAME

    def copy_into_table(
        self, table_name: str, stage_name: str, column_name: str
    ) -> None:
        """Copy data from a stage into a table."""
        key_id = cast(str, EnvVar("AWS_ACCESS_KEY_ID").get_value())
        secret_key = cast(str, EnvVar("AWS_SECRET_ACCESS_KEY").get_value())
        mapping = {
            "table_name": table_name,
            "stage_name": stage_name,
            "column_name": column_name,
            "key_id": key_id,
            "secret_key": secret_key,
        }
        self.execute_domain_script("copy_into_table", mapping)

    def atomic_copy_into_table(
        self,
        table_name: str,
        stage_name: str,
        column_name: str,
        unique_key: str | None = None,
    ) -> None:
        """Rebuild a table from a stage atomically via a staging table.

        The snapshot is copied into ``{table_name}__STAGING`` and swapped into
        the live table with one ``INSERT OVERWRITE``. When ``unique_key`` is
        given, the overwrite keeps only the freshest row per key (by the
        payload's ``update_time``) so a snapshot that caught the same record
        on two pages never commits duplicates.
        """
        key_id = cast(str, EnvVar("AWS_ACCESS_KEY_ID").get_value())
        secret_key = cast(str, EnvVar("AWS_SECRET_ACCESS_KEY").get_value())
        mapping = {
            "table_name": table_name,
            "staging_table": f"{table_name}__STAGING",
            "stage_name": stage_name,
            "column_name": column_name,
            "key_id": key_id,
            "secret_key": secret_key,
        }
        if unique_key is None:
            self.execute_domain_script("atomic_copy_into_table", mapping)
            return
        mapping["unique_key"] = unique_key
        self.execute_domain_script("atomic_copy_into_table_deduped", mapping)

    def merge_into_table(
        self,
        table_name: str,
        stage_name: str,
        column_name: str,
        unique_key: str,
    ) -> None:
        """Merge staged data into a table using the unique key."""
        key_id = cast(str, EnvVar("AWS_ACCESS_KEY_ID").get_value())
        secret_key = cast(str, EnvVar("AWS_SECRET_ACCESS_KEY").get_value())
        mapping = {
            "table_name": table_name,
            "stage_name": stage_name,
            "column_name": column_name,
            "unique_key": unique_key,
            "key_id": key_id,
            "secret_key": secret_key,
        }
        self.execute_domain_script("merge_into_table", mapping)

    def merge_dated_into_table(
        self,
        table_name: str,
        stage_name: str,
        column_name: str,
        keys: DatedMergeKeys,
    ) -> None:
        """Merge staged data into a table keyed by entity and day.

        Performance records restate one entity's metrics per day, so the key
        is the pair. Keying on the entity alone would collapse every day of
        that entity into a single row.
        """
        mapping = {
            "table_name": table_name,
            "stage_name": stage_name,
            "column_name": column_name,
            "unique_key": keys.unique_key,
            "date_key": keys.date_key,
            **self._stage_credentials(),
        }
        self.execute_domain_script("merge_dated_into_table", mapping)

    def select_conversations_needing_messages(
        self,
        backlog: MessageBacklog,
        limit: int,
        *,
        detail_table_exists: bool,
    ) -> list[dict[Any, Any] | tuple[Any, ...]]:
        """The raw rows naming each conversation a messages run should walk.

        Before the first messages load the message table does not exist, and
        every conversation is owed a walk. An empty inline relation stands in
        for it rather than a second copy of the query: the script reads the
        table only as a set of ids, so an empty set gives exactly that answer.
        """
        stored_source = (
            backlog.detail_table
            if detail_table_exists
            else (
                f"(SELECT NULL::VARIANT AS {backlog.detail_column} "
                "WHERE 1 = 0)"
            )
        )
        mapping = {
            "list_table": backlog.list_table,
            "list_column": backlog.list_column,
            "detail_table": stored_source,
            "detail_column": backlog.detail_column,
            "limit": str(int(limit)),
        }
        return self.execute_domain_script(
            "select_conversations_needing_messages", mapping
        )

    def create_table(self, table_name: str, column_name: str) -> None:
        """Create a table with the provided column."""
        schema_name = table_name.split(".", maxsplit=1)[0]
        mapping = {
            "schema_name": schema_name,
            "table_name": table_name,
            "column_name": column_name,
        }
        self.execute_domain_script("create_table", mapping)

    def create_stage_custom(
        self, s3_resource: s3.S3Resource, dir_: pathlib.Path, name: str
    ) -> None:
        """Create a stage in Snowflake using the new S3 bucket."""
        self._logger.info("Creating Snowflake stage")
        assert s3_resource.aws_access_key_id is not None
        assert s3_resource.aws_secret_access_key is not None
        key_id = cast(str, s3_resource.aws_access_key_id)
        secret_key = cast(str, s3_resource.aws_secret_access_key)
        bucket = cast(str, EnvVar("AWS_S3_BUCKET_NAME").get_value())
        mapping = {
            "bucket": bucket,
            "key_id": key_id,
            "secret_key": secret_key,
            # ``as_posix()`` rather than ``str()``: this becomes part of an
            # ``s3://`` URL, which always separates with forward slashes. On
            # Windows ``str()`` renders every separator as a backslash, and
            # Snowflake then reads them as escapes inside the quoted URL --
            # ``\\u`` (from a ``us``/``uk`` region) is rejected outright,
            # while ``\\t`` and ``\\n`` would silently corrupt the path.
            "dir_": dir_.as_posix(),
            "stage_name": name,
        }
        self.execute_domain_script("create_stage", mapping)

    def _stage_credentials(self) -> dict[str, str]:
        """The AWS credentials a ``COPY INTO`` from an external stage needs."""
        return {
            "key_id": cast(str, EnvVar("AWS_ACCESS_KEY_ID").get_value()),
            "secret_key": cast(
                str, EnvVar("AWS_SECRET_ACCESS_KEY").get_value()
            ),
        }
