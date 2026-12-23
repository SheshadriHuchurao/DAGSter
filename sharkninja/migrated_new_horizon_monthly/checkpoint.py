"""Checkpoint helpers to avoid reprocessing the same staged files."""

from typing import Any

import snowflake.connector

from sharkninja.migrated_new_horizon_monthly.query_utils import (
    create_checkpoint_table,
    get_processed_file_count,
    insert_processed_file,
)

_CHECKPOINT_TABLE_NAME = "NEW_HORIZON_MONTHLY_FILE_CHECKPOINT"
_CheckpointTableReference = tuple[str, str]
_FileCheckpointIdentity = tuple[str, str, str]


def ensure_checkpoint_table(
    cursor: snowflake.connector.cursor.SnowflakeCursor,
    table_reference: _CheckpointTableReference,
    logger: Any = None,
) -> None:
    """Ensures checkpoint table exists for processed source files."""
    database_name, schema_name = table_reference
    query = create_checkpoint_table(
        database_name, schema_name, _CHECKPOINT_TABLE_NAME
    )
    if logger:
        logger.info("Ensuring file checkpoint table exists.")
        logger.info(f"create checkpoint table sql:\n{query.strip()}")
    cursor.execute(query)


def is_file_processed(
    cursor: snowflake.connector.cursor.SnowflakeCursor,
    table_reference: _CheckpointTableReference,
    file_identity: _FileCheckpointIdentity,
    logger: Any = None,
) -> bool:
    """Checks whether file identity has already been processed."""
    query = get_processed_file_count(
        table_reference, _CHECKPOINT_TABLE_NAME, file_identity
    )
    if logger:
        logger.info("Checking file checkpoint status.")
    cursor.execute(query)
    row = cursor.fetchone()
    return bool(row and row[0] > 0)


def mark_file_processed(
    cursor: snowflake.connector.cursor.SnowflakeCursor,
    table_reference: _CheckpointTableReference,
    file_identity: _FileCheckpointIdentity,
    logger: Any = None,
) -> None:
    """Writes file identity into checkpoint table after successful load."""
    query = insert_processed_file(
        table_reference, _CHECKPOINT_TABLE_NAME, file_identity
    )
    if logger:
        logger.info("Writing file checkpoint.")
    cursor.execute(query)
