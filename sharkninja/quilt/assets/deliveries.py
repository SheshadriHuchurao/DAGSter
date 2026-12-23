"""The Quilt.AI delivery assets: delivered files appended to Snowflake."""

from collections.abc import Iterator
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.quilt import _constants, _snowflake

_TABLE_BY_ASSET: Final = {
    "quilt_runs": _snowflake.RUNS,
    "quilt_answers": _snowflake.ANSWERS,
    "quilt_components": _snowflake.COMPONENTS,
    "quilt_product_response_pools": _snowflake.PRODUCT_RESPONSE_POOLS,
}


@dagster.multi_asset(
    specs=[
        dagster.AssetSpec(
            "quilt_runs",
            description=(
                "Quilt.AI analysis runs in QUILT.RUNS, one row per "
                "delivered run file."
            ),
        ),
        dagster.AssetSpec(
            "quilt_answers",
            description=(
                "Quilt.AI answers in QUILT.ANSWERS, one row per "
                "delivered answer file."
            ),
        ),
        dagster.AssetSpec(
            "quilt_components",
            description=(
                "Quilt.AI answer components in QUILT.COMPONENTS, one row "
                "per delivered component file."
            ),
        ),
        dagster.AssetSpec(
            "quilt_product_response_pools",
            description=(
                "Quilt.AI product response pools in "
                "QUILT.PRODUCT_RESPONSE_POOLS, one row per delivered file."
            ),
        ),
    ],
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
)
def quilt_delivery(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: s3.S3Resource,
) -> Iterator[dagster.MaterializeResult]:
    """Quilt.AI delivered files in the QUILT landing tables, one row per
    file."""
    with snowflake.get_connection() as connection:
        client = _snowflake.Client(context.log, connection)
        client.create_and_set_schema()
        client.create_tables()
        client.create_stage_from_resource(
            s3_resource=new_s3_resource,
            bucket=_constants.BUCKET,
            s3_prefix=_constants.S3_PREFIX,
            stage_name=_constants.DELIVERY_STAGE,
        )
        results = {
            asset: client.copy_into_table(table, context.run_id)
            for asset, table in _TABLE_BY_ASSET.items()
        }
        unrouted = client.unrouted_files()

    for asset, table in _TABLE_BY_ASSET.items():
        result = results[asset]
        context.log.info(
            "Loaded %d file(s) and %d row(s) into %s",
            result.files_loaded,
            result.rows_loaded,
            table.name,
        )
    _fail_on_unloaded_files(context, results, unrouted)
    if sum(result.files_loaded for result in results.values()) == 0:
        # A rerun or a deleted key causes this. It is not an error.
        context.log.warning(
            "No new Quilt delivery files under s3://%s/%s/",
            _constants.BUCKET,
            _constants.S3_PREFIX,
        )

    database = dagster.EnvVar("SNOWFLAKE_DATABASE").get_value()
    for asset, table in _TABLE_BY_ASSET.items():
        result = results[asset]
        yield dagster.MaterializeResult(
            asset_key=asset,
            metadata={
                "files_loaded": result.files_loaded,
                "rows_loaded": result.rows_loaded,
                "snowflake_table": f"{database}.{table.name}",
            },
        )


def _fail_on_unloaded_files(
    context: dagster.AssetExecutionContext,
    results: dict[str, _snowflake.CopyResult],
    unrouted: tuple[str, ...],
) -> None:
    """Logs skipped and unrouted files and fails the run if any exist."""
    failed = [
        item for result in results.values() for item in result.failed_files
    ]
    for file, error in failed:
        context.log.error("Quilt file %s did not load: %s", file, error)
    for file in unrouted:
        context.log.error(
            "Quilt file %s is in a folder that no landing table loads",
            file,
        )
    names = [file for file, _ in failed] + list(unrouted)
    if names:
        # Rows from the good files stay committed. The next run retries only
        # the failed files.
        raise dagster.Failure(
            description=(
                f"{len(names)} Quilt file(s) did not load: " + ", ".join(names)
            )
        )
