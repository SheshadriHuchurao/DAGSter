"""Create resource for Oracle table to setup different job/asset for each table"""

from dagster import resource


@resource(config_schema={"table_name": str})
def oracle_atp_table_name_resource(init_context) -> str:
    """Return the configured Oracle table name."""
    return init_context.resource_config["table_name"]
