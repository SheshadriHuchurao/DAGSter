"""Assets for the weekly Mercado Libre vendor performance report.

See `meli_vendor_performance.md` for the flow and the data sets.
"""

import datetime
import pathlib
import re
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.meli_vendor_performance import (
    _api,
    _constants,
    _transform,
)

WEEKLY_PARTITIONS_DEF: Final = dagster.WeeklyPartitionsDefinition(
    start_date=_constants.PARTITION_START_DATE,
    day_offset=_constants.MONDAY_DAY_OFFSET,
    timezone=_constants.TIMEZONE,
)

_DATA_SET_DEFS: Final = {
    name: division.PartitionedDataSetDef(_constants.DOMAIN, name)
    for name in _transform.FIELD_NAMES_BY_DATA_SET
}


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=WEEKLY_PARTITIONS_DEF,
    group_name=_constants.GROUP_NAME,
)
def meli_vendor_performance_s3(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
) -> None:
    """Compressed CSV files in S3 of one report week, one for each data set."""
    week_start = datetime.date.fromisoformat(context.partition_key)
    report = _api.fetch_weekly_report(
        _read_env_var(_constants.CLIENT_ID_ENV_VAR),
        _read_env_var(_constants.CLIENT_SECRET_ENV_VAR),
        week_start,
        context.log,
    )
    request_date = week_start + datetime.timedelta(
        days=_constants.REQUEST_DATE_OFFSET_DAYS
    )
    rows_by_data_set = _transform.normalize_report(report, request_date)
    for data_set_name, rows in rows_by_data_set.items():
        compressed_csv = utils.convert_to_csv(
            rows, _transform.FIELD_NAMES_BY_DATA_SET[data_set_name]
        )
        utils.upload_to_s3(
            new_s3_resource,
            _partition_def(data_set_name, week_start),
            compressed_csv,
            bucket=constants.NEW_AWS_BUCKET,
        )
        context.log.info("Uploaded %d rows of %s", len(rows), data_set_name)


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[meli_vendor_performance_s3],
    partitions_def=WEEKLY_PARTITIONS_DEF,
    group_name=_constants.GROUP_NAME,
)
def meli_periods_table(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """The periods which each weekly report covers, in a Snowflake table."""
    _merge_into_table(context, new_s3_resource, snowflake, _constants.PERIODS)


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[meli_vendor_performance_s3],
    partitions_def=WEEKLY_PARTITIONS_DEF,
    group_name=_constants.GROUP_NAME,
)
def meli_summary_metrics_table(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Account metrics for each period of each weekly report, in a table."""
    _merge_into_table(
        context, new_s3_resource, snowflake, _constants.SUMMARY_METRICS
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[meli_vendor_performance_s3],
    partitions_def=WEEKLY_PARTITIONS_DEF,
    group_name=_constants.GROUP_NAME,
)
def meli_products_table(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Sales and stock of each product in each weekly report, in a table."""
    _merge_into_table(context, new_s3_resource, snowflake, _constants.PRODUCTS)


def _merge_into_table(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
    data_set_name: str,
) -> None:
    """Merges the partition of a data set into its Snowflake table."""
    week_start = datetime.date.fromisoformat(context.partition_key)
    data_set_def = _DATA_SET_DEFS[data_set_name]
    # Each run has its own batch table. No other run can replace or drop it.
    batch_series = _batch_series(week_start, context.run_id)
    batch_table_name = f"{data_set_name}_{batch_series}_batch"
    with snowflake.get_connection() as connection:
        client = _Client(
            context.log, new_s3_resource, data_set_def, connection
        )
        client.create_table_declare_schema()
        try:
            merge_result = client.merge_partitions_into_table(
                [_partition_def(data_set_name, week_start)],
                batch_series_name=batch_series,
            )
        finally:
            client.execute_domain_script(
                "drop_batch_table", {"batch_table_name": batch_table_name}
            )
        _log_merge(
            context,
            f"{connection.database}.{connection.schema}.{data_set_name}",
            merge_result,
        )


def _log_merge(
    context: dagster.AssetExecutionContext,
    table: str,
    merge_result: list[Any],
) -> None:
    """Logs the table and the row counts of a merge. Saves the counts too."""
    inserted, updated = (int(count) for count in merge_result[0][:2])
    context.log.info(
        "Merged %d rows into %s: %d inserted, %d updated",
        inserted + updated,
        table,
        inserted,
        updated,
    )
    context.add_output_metadata(
        {
            "table": table,
            "rows_merged": inserted + updated,
            "rows_inserted": inserted,
            "rows_updated": updated,
        }
    )


def _batch_series(week_start: datetime.date, run_id: str) -> str:
    """Returns the name part of the batch table of one run, for one week."""
    run_token = re.sub(r"[^0-9a-z]", "", run_id.lower())[:12] or "local"
    return f"{week_start:%Y%m%d}_{run_token}"


def _partition_def(
    data_set_name: str, week_start: datetime.date
) -> division.DailyPartitionDef:
    """Returns the partition which holds a week. The date is its Monday."""
    return division.DailyPartitionDef(
        data_set_def=_DATA_SET_DEFS[data_set_name], date=week_start
    )


def _read_env_var(name: str) -> str:
    """Returns the value of a required environment variable."""
    value = dagster.EnvVar(name).get_value()
    if not value:
        raise ValueError(f"The environment variable {name} is not set")
    return value


class _Client(sn_snowflake.Client):
    """A Snowflake client whose stage is over the bucket of the data team."""

    def create_stage(
        self, s3_resource: s3.S3Resource, dir_: pathlib.Path, name: str
    ) -> None:
        """Creates the stage over the bucket of the data team."""
        self.create_stage_from_resource(
            s3_resource, constants.NEW_AWS_BUCKET, str(dir_), name
        )
