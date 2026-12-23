"""In this package are Dagster assets."""

import re

from dagster_snowflake import SnowflakeResource

from dagster import AssetExecutionContext

# pylint: disable=line-too-long


def gen_query(source_table, destination_table):
    """generate create or replace table query"""
    return f"""create or replace table {destination_table} as (select * from {source_table});"""


def sync_table(
    context: AssetExecutionContext,
    snowflake_resource: SnowflakeResource,
    source_table: str,
    destination_table: str,
) -> None:
    """Create schema, run query to copy data, and log results."""

    schema = destination_table.split(".")[0]
    with snowflake_resource.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(f"create schema if not exists {schema}")
        cursor.execute(gen_query(source_table, destination_table))
        context.log.info(cursor.fetchall())


def query_column_names(source_table: str) -> str:
    """Get column names from a source table."""
    return f"show columns in {source_table};"


def is_valid_identifier(identifier: str) -> bool:
    """Check if the identifier is a valid Snowflake identifier."""
    # Snowflake identifiers must start with a letter or underscore,
    # and can contain letters, digits, underscores, and dollar signs.
    if re.fullmatch("[a-zA-Z_][a-zA-Z0-9_$]*", identifier) is not None:
        return True
    return False


def column_alias(column_name: str) -> str:
    """Generate a valid column alias for Snowflake."""
    quoted = f'"{column_name}"'
    if not is_valid_identifier(column_name):
        return quoted
    return f"{quoted} as {column_name}"


def get_column_aliases(column_info) -> str:
    """Get column aliases for the columns in the source table."""
    column_aliases = []
    for c in column_info:
        column_aliases.append(column_alias(c[2]))
    return ", ".join(column_aliases)


def gen_query_with_col_aliases(
    source_table: str, destination_table: str, columns_select: str
) -> str:
    """generate create or replace table query"""
    return f"create or replace table {destination_table} as (select {columns_select} from {source_table});"


def gen_table_sync_dict(
    source_db: str,
    source_schema: str,
    target_schema: str,
    table_names: list[str],
) -> list[dict]:
    """Generate a list of dictionaries for table synchronization."""
    return [
        {
            "source_table": f"{source_db}.{source_schema}.{table_name}",
            "destination_table": f"{target_schema}.{table_name.replace('"', '')}",
        }
        for table_name in table_names
    ]


# pylint: disable=too-many-arguments
# pylint: disable=too-many-positional-arguments
def sync_table_smart(
    context: AssetExecutionContext,
    snowflake_resource: SnowflakeResource,
    source_db: str,
    source_schema: str,
    target_schema: str,
    table_names: list[str],
) -> None:
    """Synchronize tables from source to target schema."""

    table_sync_dict = gen_table_sync_dict(
        source_db=source_db,
        source_schema=source_schema,
        target_schema=target_schema,
        table_names=table_names,
    )
    with snowflake_resource.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(f"create schema if not exists {target_schema}")
        for q in table_sync_dict:
            cursor.execute(query_column_names(q["source_table"]))
            result = cursor.fetchall()
            columns_select = get_column_aliases(result)
            cursor.execute(
                gen_query_with_col_aliases(
                    q["source_table"], q["destination_table"], columns_select
                )
            )
    context.log.info("Data synchronization completed successfully.")
