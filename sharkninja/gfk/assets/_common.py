"""Shared utilities for GFK asset modules."""

import snowflake.connector

import dagster


def log_row_count(
    connection: snowflake.connector.SnowflakeConnection,
    table_name: str,
    context: dagster.AssetExecutionContext,
) -> None:
    """Queries the row count and attaches it and the target table as metadata."""
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), COUNT(*) "
            f"FROM {table_name}"
        )
        result = cursor.fetchone()
    database, schema, total_records = result if result else (None, None, 0)
    context.log.info(
        f"Loaded {total_records} records into "
        f"database={database} schema={schema} table={table_name}"
    )
    context.add_output_metadata(
        {
            "total_records": total_records,
            "database": str(database),
            "schema": str(schema),
            "table_name": table_name,
        }
    )
