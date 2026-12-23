"""Manual job that rebuilds a SEKO table.

It is an op, not an asset, because the invoice assets own the tables. The logic is in `_rebuild`.
"""

import datetime
from typing import Final, Literal

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.seko import _constants
from sharkninja.seko.assets import _rebuild

_REGIONS = {region.name: region for region in _constants.REGIONS}


class TableRebuildConfig(dagster.Config):
    """Run config: the region to rebuild, invoices to leave out, and a backup
    or unfinished build to drop."""

    region: Literal["us", "ca"]
    delete_invoices: list[str] = []
    drop_backup: str = ""


@dagster.op(
    required_resource_keys={"s3_resource", "snowflake"},
    config_schema=TableRebuildConfig.to_fields_dict(),
)
def rebuild_snowflake_table(context: dagster.OpExecutionContext) -> None:
    """Rebuilds one region's table, then applies the extras."""
    config = TableRebuildConfig(**context.op_config)
    region = _REGIONS[config.region]
    snowflake: dagster_snowflake.SnowflakeResource = (
        context.resources.snowflake
    )
    s3_resource: s3.S3Resource = context.resources.s3_resource
    with snowflake.get_connection() as connection:
        client = sn_snowflake.Client(
            context.log, s3_resource, region.data_set_def, connection
        )
        # A new connection starts with no schema selected.
        client.create_and_set_schema()
        with connection.cursor() as cursor:
            outcome = _rebuild.run(
                cursor,
                region.table_name,
                datetime.datetime.now(datetime.timezone.utc),
                context.log,
                _rebuild.Extras(
                    tuple(config.delete_invoices), config.drop_backup
                ),
            )
    context.log.info(
        "Backups of %s now held: %s",
        region.table_name,
        outcome.backups or "none",
    )


# This is a GraphDefinition, not a decorated function, because the decorator
# calls the op with no arguments. Type checkers reject that call.
TABLE_REBUILD_JOB: Final = dagster.GraphDefinition(
    name=f"{_constants.DOMAIN}_table_rebuild",
    description=(
        "Rebuilds a SEKO invoice table whose columns no longer match its "
        "definition, "
        "keeping the old table as a timestamped backup. Run by hand."
    ),
    node_defs=[rebuild_snowflake_table],
).to_job(tags={"domain": str(_constants.DOMAIN)})
