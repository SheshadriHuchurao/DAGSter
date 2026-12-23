"""Snowflake helper for the CreatorIQ ingestion pipeline."""

import dataclasses
import logging
import pathlib
from typing import Any

import snowflake.connector

import dagster
from sharkninja.common import snowflake as sn_snowflake

from . import _constants

_SQL_DIR_NAME = "sql"


@dataclasses.dataclass(frozen=True)
class BatchCounts:
    """Row, distinct key and keyless row counts of one run's batch table."""

    rows: int
    keys: int
    keyless: int = 0


@dataclasses.dataclass(frozen=True)
class MergeCounts:
    """Rows inserted, updated and flagged deleted by one load."""

    inserted: int
    updated: int
    flagged_deleted: int


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for the CreatorIQ tables of one instance."""

    def __init__(
        self,
        logger: logging.Logger | dagster.DagsterLogManager,
        connection: snowflake.connector.connection.SnowflakeConnection,
        instance: _constants.Instance,
    ) -> None:
        super().__init__(logger, connection)
        self._instance = instance

    def create_table(self, table: _constants.Table) -> None:
        """Creates the schema and the target table if absent."""
        self.execute_domain_script(
            "create_table",
            {
                "schema_name": table.instance.schema_name,
                "table_name": table.table,
                "key_columns_ddl": ",\n    ".join(
                    f"{key.column} VARCHAR NOT NULL" for key in table.keys
                ),
            },
        )

    def copy_into_batch(
        self, table: _constants.Table, folder: str
    ) -> BatchCounts:
        """Copies one run's S3 folder into the session's batch table."""
        batch = {"batch_table_name": table.batch_table}
        self.execute_domain_script("create_batch_table", batch)
        self.execute_domain_script("truncate_batch", batch)
        self.execute_domain_script(
            "copy_into_batch",
            {
                "batch_table_name": table.batch_table,
                "stage_name": table.stage,
                "folder": folder,
            },
        )
        rows = self.execute_domain_script(
            "count_batch",
            {
                "batch_table_name": table.batch_table,
                "key_values": ", ".join(
                    _json_value("json_data", key) for key in table.keys
                ),
                "keyless_condition": " OR ".join(
                    f"{_json_value('json_data', key)} IS NULL"
                    for key in table.keys
                ),
            },
        )
        row_count, key_count, keyless_count = _first_row(rows)[:3]
        return BatchCounts(
            rows=int(row_count),
            keys=int(key_count),
            keyless=int(keyless_count),
        )

    def merge_and_flag_deleted(
        self, table: _constants.Table, incomplete_campaign_ids: list[str]
    ) -> MergeCounts:
        """Merges the batch into the table and flags rows it no longer has.

        Campaigns in incomplete_campaign_ids are left out of the flagging.
        """
        columns = [key.column for key in table.keys]
        merged = self.execute_domain_script(
            "merge_into_table",
            {
                "table_name": table.table,
                "batch_table_name": table.batch_table,
                "key_select": ",\n        ".join(
                    f"{_json_value('json_data', key)} AS {key.column}"
                    for key in table.keys
                ),
                # A JSON null passes IS NOT NULL, so IS_NULL_VALUE catches it.
                "keys_not_null": " AND ".join(
                    f'json_data:"{key.json_key}" IS NOT NULL'
                    f' AND NOT IS_NULL_VALUE(json_data:"{key.json_key}")'
                    for key in table.keys
                ),
                "key_columns": ", ".join(columns),
                "match_condition": " AND ".join(
                    f"target.{column} = source.{column}" for column in columns
                ),
                "source_key_columns": ", ".join(
                    f"source.{column}" for column in columns
                ),
                "retrieved_at_key": _constants.RETRIEVED_AT_KEY,
            },
        )
        flagged = self.execute_domain_script(
            "flag_deleted",
            {
                "table_name": table.table,
                "batch_table_name": table.batch_table,
                "batch_match_condition": " AND ".join(
                    f"{_json_value('batch.json_data', key)} = "
                    f"target.{key.column}"
                    for key in table.keys
                ),
                "campaign_scope": _campaign_scope(
                    table, incomplete_campaign_ids
                ),
            },
        )
        inserted, updated = _first_row(merged)[:2]
        return MergeCounts(
            inserted=int(inserted),
            updated=int(updated),
            flagged_deleted=int(_first_row(flagged)[0]),
        )

    @property
    def _schema_name(self) -> str:
        return self._instance.schema_name

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME


def _first_row(
    rows: list[dict[Any, Any] | tuple[Any, ...]],
) -> tuple[Any, ...]:
    """The first result row of a script, which must be a tuple."""
    if not rows or not isinstance(rows[0], tuple):
        raise RuntimeError(f"Expected a result row, got {rows!r}")
    return rows[0]


def _json_value(column: str, key: _constants.KeyColumn) -> str:
    """SQL reading one key field out of a VARIANT column as text.

    A JSON null would cast to the text 'null', so it is made a SQL NULL first.
    """
    return f'STRIP_NULL_VALUE({column}:"{key.json_key}")::VARCHAR'


def _campaign_scope(
    table: _constants.Table, incomplete_campaign_ids: list[str]
) -> str:
    """SQL that keeps incomplete campaigns out of the deleted flagging."""
    if not incomplete_campaign_ids:
        return ""
    if not table.per_campaign:
        raise ValueError(f"{table.name} is not read per campaign")
    if not all(cid.isdigit() for cid in incomplete_campaign_ids):
        raise ValueError("Campaign ids must be digits only")
    ids = ", ".join(f"'{cid}'" for cid in incomplete_campaign_ids)
    return f"AND target.campaign_id NOT IN ({ids})"
