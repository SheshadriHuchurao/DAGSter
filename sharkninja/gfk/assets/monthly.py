"""In this module are monthly Dagster assets."""

import pathlib
from dataclasses import dataclass
from typing import Any, Final

import dagster_snowflake
import pandas as pd
import requests
from dagster_aws import s3

import dagster
from dagster import ResourceParam
from sharkninja.common import constants, division, partition_utils, utils
from sharkninja.gfk import _constants as _gfk_constant
from sharkninja.gfk import _file_checks
from sharkninja.gfk import _snowflake as _gfk_snowflake
from sharkninja.gfk import _startrack_portal as _gfk_portal
from sharkninja.gfk.assets import _common
from sharkninja.gfk.resources import _utils as _gfk_utils

_HTTP_OK: Final = 200
_MONTHLY_PERIOD_RULE: Final = _file_checks.PeriodRule(
    column="period",
    pattern=_gfk_constant.MONTHLY_PERIOD_PATTERN,
    example="SEP 26",
)


# pylint: disable=R0801
@dataclass
class LoadContext:
    """Holds shared objects for loading steps to avoid long arg lists."""

    context: dagster.AssetExecutionContext
    s3_resource: s3.S3Resource
    sf_conn: Any


class _ReportPartitionFile(
    division.FileDef
):  # pylint: disable=too-few-public-methods
    """File definition for a report-specific monthly partition file."""

    path_relative_to_data_set: pathlib.Path

    def __init__(
        self, path: pathlib.Path, path_relative_to_data_set: pathlib.Path
    ) -> None:
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(
            self, "path_relative_to_data_set", path_relative_to_data_set
        )


def gfk_monthly_raw(
    context: dagster.AssetExecutionContext,
    startrack_portal: _gfk_portal.Resource,
    gfk_report: ResourceParam[dict],
) -> pd.DataFrame:
    """Step 1: Call GfK API and return raw DataFrame."""

    report_id = str(gfk_report["report_id"])
    report_name = gfk_report["report_name"]

    context.log.info(
        f"Checking existence of report {report_name} ({report_id})"
    )

    try:
        report_exists = startrack_portal.get_monthly_report_exists(
            report_id,
            report_name,
        )
    except requests.exceptions.RequestException as error:
        context.log.error(
            f"Failed checking report {report_name} ({report_id}): {error}"
        )
        raise
    if report_exists != "Success":
        raise RuntimeError(
            f"Report {report_name} ({report_id}) not found or not accessible"
        )

    context.log.info(f"Fetching data for report {report_name} ({report_id})")
    try:
        report_data_resp = startrack_portal.get_monthly_report_data(
            report_id,
            report_name,
        )
    except requests.exceptions.RequestException as error:
        context.log.error(
            f"Failed fetching data for report "
            f"{report_name} ({report_id}): {error}"
        )
        raise
    status_code = getattr(report_data_resp, "status_code", _HTTP_OK)
    if status_code != _HTTP_OK:
        raise RuntimeError(
            f"Report data request failed for report {report_name} "
            f"({report_id}) with status {status_code}"
        )

    df = _file_checks.read_report(report_data_resp.content)
    if df is None or df.empty:
        context.log.warning(f"No data returned for report {report_name}")
        # Raise here if you want the asset to fail instead of silently skipping
        raise RuntimeError(f"No data returned for report {report_name}")

    file_name = _gfk_portal.extract_file_name(report_data_resp)
    context.log.info(
        f"Got {len(df)} rows for report {report_name} from file "
        f"{file_name or '<not provided by StarTrack>'}"
    )
    return df


def gfk_monthly_transformed(
    context: dagster.AssetExecutionContext,
    gfk_monthly_raw_df: pd.DataFrame,
    gfk_report: ResourceParam[dict],
) -> pd.DataFrame:
    """Step 2: Transform raw GfK DataFrame into canonical schema."""

    context.log.info("Renaming columns to canonical schema")

    data_key = gfk_report["data_key"].upper()

    # Pick the correct rename map from constants
    try:
        rename_map = _gfk_constant.MONTHLY_RENAME_MAPS[data_key]
    except KeyError as exc:
        raise ValueError(
            f"No rename map defined for data_key: {data_key}"
        ) from exc

    context.log.info(f"Applying rename map for {data_key}")

    rules = _file_checks.FileRules(
        cadence="monthly",
        data_key=data_key,
        rename_map=rename_map,
        canonical_columns=_gfk_constant.MONTHLY_CANONICAL_COLUMNS[data_key],
        required_columns=_gfk_constant.MONTHLY_REQUIRED_VALUE_COLUMNS[
            data_key
        ],
        period=_MONTHLY_PERIOD_RULE,
        numeric_columns=_gfk_constant.MONTHLY_NUMERIC_COLUMNS,
    )
    normalized_col_df = _file_checks.check_and_normalize(
        context.log,
        gfk_monthly_raw_df,
        rules,
        f"Report {gfk_report.get('report_name')} "
        f"({gfk_report.get('report_id')})",
    )

    context.log.info(
        f"Columns after normalize/order: {list(normalized_col_df.columns)}"
    )

    context.log.info("Transformation complete")
    return normalized_col_df


def gfk_monthly_s3_partition(
    context: dagster.AssetExecutionContext,
    gfk_s3_resource: s3.S3Resource,
    gfk_monthly_transformed_df: pd.DataFrame,
    gfk_report: ResourceParam[dict],
) -> str:
    """Step 3: Upload transformed data to S3 and return report-relative path."""
    # S3 path has /<env>/gfk/{brands,items}-monthly-revised/<report_id>/YYYY/MM/DD.csv.gz

    report_id = str(gfk_report["report_id"])
    table_name = _gfk_utils.get_table_name_by_report_id(report_id)  # type: ignore[arg-type]

    data_set_def = division.PartitionedDataSetDef(
        _gfk_constant.GFK, str(table_name).lower()
    )

    load_ctx = LoadContext(
        context=context,
        s3_resource=gfk_s3_resource,
        sf_conn=None,  # not used in this step
    )

    context.log.info(
        f"[S3] Building partition def for dataset {data_set_def.path}.{data_set_def.data_set_name}"
    )
    partition_def = partition_utils.build_partition_def(
        data_set_def,
        context.partition_key,
    )
    report_partition_def = _build_report_partition_file(
        data_set_def,
        report_id,
        partition_def.path_relative_to_data_set,
    )

    gzip_buffer = _gfk_utils.compress_dataframe(gfk_monthly_transformed_df)

    utils.upload_to_s3(
        load_ctx.s3_resource,
        report_partition_def,
        gzip_buffer,
        bucket=_gfk_constant.DAGSTER_AWS_BUCKET,
    )

    context.log.info(
        f"[S3] Uploaded data to S3 at {report_partition_def.path}"
    )

    # Return only the dataset-relative partition key so downstream assets can
    # reconstruct environment-specific full paths (bucket/base path) at runtime.
    # Normalize separators to "/" because pathlib may emit "\" on Windows
    # ensures the returned partition key is always consistent, regardless of OS.
    return str(report_partition_def.path_relative_to_data_set).replace(
        "\\", "/"
    )


def gfk_monthly_snowflake_loaded(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    gfk_s3_resource: s3.S3Resource,
    gfk_monthly_s3_partition_path: str,
    gfk_report: ResourceParam[dict],
):
    """Step 4: Load the staged monthly data from S3 into Snowflake."""
    report_id = str(gfk_report["report_id"])
    table_name = _gfk_utils.get_table_name_by_report_id(report_id)  # type: ignore[arg-type]

    data_set_def = division.PartitionedDataSetDef(
        _gfk_constant.GFK, str(table_name).lower()
    )

    context.log.info(
        f"[SNOWFLAKE] Copying data into Snowflake table {table_name} "
        f"from partition path {gfk_monthly_s3_partition_path}"
    )

    with snowflake.get_connection() as sf_conn:
        load_ctx = LoadContext(
            context=context,
            s3_resource=gfk_s3_resource,
            sf_conn=sf_conn,
        )

        report_partition_def = _report_partition_file_from_relative_path(
            data_set_def,
            gfk_monthly_s3_partition_path,
        )

        load_to_snowflake(
            load_ctx,
            str(table_name),
            data_set_def,
            report_partition_def,
        )

    context.log.info(f"[SNOWFLAKE] Load into {table_name} complete")


def build_monthly_assets_for_report(report_cfg: dict[str, Any]) -> list[Any]:
    """Build a distinct monthly asset chain for a specific report config."""
    safe_name = get_report_safe_name(report_cfg)

    @dagster.asset(
        name=f"gfk_monthly_raw__{safe_name}",
        compute_kind=constants.S3,
        partitions_def=_gfk_constant.PARTITIONS_DEF,
        group_name=_gfk_constant.MONTHLY_GROUP_NAME,
    )
    def monthly_raw_asset(
        context: dagster.AssetExecutionContext,
        startrack_portal: _gfk_portal.Resource,
    ) -> pd.DataFrame:
        """Create the raw monthly report dataset for one configured report."""
        return gfk_monthly_raw(context, startrack_portal, report_cfg)

    @dagster.asset(
        name=f"gfk_monthly_transformed__{safe_name}",
        compute_kind=constants.S3,
        partitions_def=_gfk_constant.PARTITIONS_DEF,
        group_name=_gfk_constant.MONTHLY_GROUP_NAME,
        ins={
            "monthly_raw_df": dagster.AssetIn(key=monthly_raw_asset.key),
        },
    )
    def monthly_transformed_asset(
        context: dagster.AssetExecutionContext,
        monthly_raw_df: pd.DataFrame,
    ) -> pd.DataFrame:
        """Create the transformed monthly report dataset for one report."""
        return gfk_monthly_transformed(context, monthly_raw_df, report_cfg)

    @dagster.asset(
        name=f"gfk_monthly_s3_partition__{safe_name}",
        compute_kind=constants.S3,
        partitions_def=_gfk_constant.PARTITIONS_DEF,
        group_name=_gfk_constant.MONTHLY_GROUP_NAME,
        ins={
            "monthly_transformed_df": dagster.AssetIn(
                key=monthly_transformed_asset.key
            ),
        },
    )
    def monthly_s3_partition_asset(
        context: dagster.AssetExecutionContext,
        gfk_s3_resource: s3.S3Resource,
        monthly_transformed_df: pd.DataFrame,
    ) -> str:
        """Create the staged monthly S3 partition path for one report."""
        return gfk_monthly_s3_partition(
            context,
            gfk_s3_resource,
            monthly_transformed_df,
            report_cfg,
        )

    @dagster.asset(
        name=f"gfk_monthly_snowflake_loaded__{safe_name}",
        compute_kind=constants.SNOWFLAKE,
        partitions_def=_gfk_constant.PARTITIONS_DEF,
        group_name=_gfk_constant.MONTHLY_GROUP_NAME,
        ins={
            "monthly_s3_partition_path": dagster.AssetIn(
                key=monthly_s3_partition_asset.key
            ),
        },
    )
    def monthly_snowflake_loaded_asset(
        context: dagster.AssetExecutionContext,
        snowflake: dagster_snowflake.SnowflakeResource,
        gfk_s3_resource: s3.S3Resource,
        monthly_s3_partition_path: str,
    ):
        """Load one report's staged monthly data into Snowflake."""
        return gfk_monthly_snowflake_loaded(
            context,
            snowflake,
            gfk_s3_resource,
            monthly_s3_partition_path,
            report_cfg,
        )

    return [
        monthly_raw_asset,
        monthly_transformed_asset,
        monthly_s3_partition_asset,
        monthly_snowflake_loaded_asset,
    ]


def load_to_snowflake(
    load_ctx: LoadContext, table_name: str, data_set_def, partition_def
) -> None:
    """Load partitioned data into Snowflake."""
    load_ctx.context.log.info(
        f"Copying data into Snowflake table {table_name}"
    )
    snowflake_client = _gfk_snowflake.MonthlyClient(
        load_ctx.context.log,
        load_ctx.s3_resource,
        data_set_def,
        load_ctx.sf_conn,
    )
    snowflake_client.copy_file_into_table(table_name, partition_def)
    _common.log_row_count(load_ctx.sf_conn, table_name, load_ctx.context)
    load_ctx.context.log.info(f"Copied data into Snowflake table {table_name}")


def _build_report_partition_file(
    data_set_def: division.PartitionedDataSetDef,
    report_id: str,
    base_relative_path: pathlib.Path,
) -> _ReportPartitionFile:
    """Build a report-scoped partition file path to avoid copy collisions."""
    relative_path = pathlib.Path(report_id) / base_relative_path
    return _ReportPartitionFile(
        path=data_set_def.path / relative_path,
        path_relative_to_data_set=relative_path,
    )


def _report_partition_file_from_relative_path(
    data_set_def: division.PartitionedDataSetDef,
    relative_path: str,
) -> _ReportPartitionFile:
    """Rebuild report-scoped partition file object from persisted path text."""
    rel_path = pathlib.Path(relative_path)
    return _ReportPartitionFile(
        path=data_set_def.path / rel_path,
        path_relative_to_data_set=rel_path,
    )


def get_report_safe_name(report_cfg: dict[str, Any]) -> str:
    """Return a Dagster-safe suffix for a report-specific asset chain."""
    return (
        str(report_cfg["report_name"])
        .lower()
        .replace(" ", "_")
        .replace("+", "")
    )
