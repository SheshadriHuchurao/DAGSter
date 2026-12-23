"""This module contains srm item cost data ingestion assets."""

# pylint: disable=R0801
import pathlib
import posixpath
import string
from pathlib import PurePosixPath
from types import SimpleNamespace
from typing import Final, cast

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import constants, dbt, division, env_id, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.financial_planning import _constants
from sharkninja.financial_planning.resources import utils as _utils

DATA_SET_DEF: Final = division.PartitionedDataSetDef(
    _constants.FINANCIAL_PLANNING,
    "srm_item_cost",
)

_FILE_NAME_TEMPLATE: Final = string.Template("SRM_Item_Cost_File_${date}.xlsx")
_PARTITIONS_DEF: Final = dagster.DailyPartitionsDefinition(
    # Setting `end_offset=1` allows the file having the current date in its name
    start_date="2025-10-01",
    end_offset=1,
)

SFTP_DIRECTORY: Final = pathlib.Path("/Finance_FP&O_for_Data_Team")

_DOWNLOAD_DIR: Final = pathlib.Path(".")

S3_ROOT = DATA_SET_DEF.path.as_posix() + "/"
_S3_DIR = DATA_SET_DEF.path.as_posix() + "/"


@dagster.asset(compute_kind=constants.SFTP, partitions_def=_PARTITIONS_DEF)
def srm_item_cost_local(
    context: dagster.AssetExecutionContext,
    finance_planning_sftp_resource: sftp.Resource,
):
    """A raw file on the local file system."""

    source_file = context.run.tags.get("srm_item_cost_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'srm_item_cost_source_file'. "
            "This asset must be launched by the sensor that sets "
            "tags={'srm_item_cost_source_file': <filename>}."
        )

    remote_path = PurePosixPath(
        posixpath.join(str(SFTP_DIRECTORY), str(source_file))
    ).as_posix()

    context.log.info(f"Downloading file from SFTP: {remote_path}")

    utils.download_file_from_sftp(
        context=context,
        sftp_file_path=pathlib.Path(remote_path),
        sftp_resource=finance_planning_sftp_resource,
        download_dir=_DOWNLOAD_DIR,
    )

    context.log.info(
        f"Downloaded '{source_file}' to local dir: {_DOWNLOAD_DIR}"
    )


@dagster.asset(
    partitions_def=_PARTITIONS_DEF,
    deps=[dagster.AssetKey("srm_item_cost_local")],
)
def srm_item_cost_gzipped(
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """Convert downloaded Excel to gzipped CSV."""

    source_file = context.run.tags.get("srm_item_cost_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'srm_item_cost_source_file'."
        )

    srm_item_cost_local_path = _DOWNLOAD_DIR / source_file

    if not srm_item_cost_local_path.exists():
        context.log.info("No file found. Skipping conversion.")

    context.log.debug(
        f"Converting item cost `{srm_item_cost_local_path}` to CSV"
    )
    excel_df = pd.read_excel(
        srm_item_cost_local_path,
        sheet_name="Sheet1",
        skiprows=3,
    )

    excel_df = _utils.drop_first_blank_column(excel_df)

    excel_df.columns = excel_df.columns.str.replace(
        r"[\r\n]+", " ", regex=True
    ).str.strip()  # remove embedded newlines  # trim edges
    excel_df.columns = _utils.normalize_columns(excel_df.columns)

    excel_df_column_renamed = excel_df.rename(
        columns={
            "unique key": "unique_key",
            "row number": "row_number",
            "submit date (formatted)": "submit_date_formatted",
            "month": "month",
            "year": "year",
            "cost change at p&l fx": "cost_change_at_p_n_l_fx",
            "country": "country",
            "company": "company",
            "rfq created bu": "rfq_created_bu",
            "specific bu": "specific_bu",
            "bu flag": "bu_flag",
            "sku name": "item_code",
            "smart number": "smart_number",
            "long description": "long_description",
            "freight terms": "freight_terms",
            "sequence no.": "sequence_no",
            "supplier": "supplier",
            "short name": "supplier_short_name",
            "supplier site": "supplier_site",
            "model family": "model_family",
            "brand": "brand",
            "user item type": "user_item_type",
            "category": "category",
            "sub-category": "sub_category",
            "purchaser": "purchaser",
            "effective date": "effective_date",
            "expired date": "expired_date",
            "submit date": "submit_date",
            "final customer name": "final_customer_name",
            "quantity from": "quantity_from",
            "quantity to": "quantity_to",
            "purchased opp.buy qty": "purchased_opp_buy_qty",
            "price currency": "currency",
            "supplier currency": "supplier_currency",
            "original price at std fx": "original_price",
            "quoted price at std fx": "quoted_price",
            "quoted price(usd) at std fx": "quoted_price_usd",
            "new price at purch fx": "base_price",
            "unit price at purch fx": "unit_price",
            "total price difference at std fx": "total_price_difference",
            "split price difference at std fx": "split_price_difference",
            "change reason": "change_reason",
            "price change type": "price_change_type",
            "price category": "price_category",
            "specific special events": "specific_special_events",
            "reason for price change": "reason_for_price_change",
            "saving": "saving",
            "saving type": "saving_source",
            "saving start date": "saving_start_date",
            "saving end date": "saving_end_date",
            "std fx": "std_fx",
            "purch fx": "act_fx",
            "ecn#": "ecn_varchar2",
            "rfq#": "rfq_varchar2",
            "promotion type": "promotion_type",
            "mp type": "mp_type",
            "remark": "remarks",
            "mu rate(%)": "mu_rate_percentage",
            "patent cost": "patent_cost",
            "active": "active",
            "fx related parts at std fx": "fx_related_parts",
            "non-fx related parts at std fx": "non_fx_related_parts",
            "net price at std fx": "net_price",
            "freight cost usd/unit": "freight_cost",
            "tooling amortization cost usd/unit": "tooling_amortization_cost",
            "special promotion": "special_promotion",
            "warranty rebate(percentage)": "warranty_rebate_percentage",
            "warranty rebate(amount)": "warranty_rebate_amount",
            "price basis": "basis_price",
            "p&l fx": "p_n_l_fx",
            "original price at p&l fx": "original_price_at_p_n_l_fx",
            "new price at p&l fx": "new_price_at_p_n_l_fx",
            "split price difference at p&l fx": "split_price_difference_at_p_n_l_fx",
            "original price at purch fx": "original_price_at_purch_fx",
            "new price at purch fx calc": "new_price_at_purch_fx",
            "conversion check": "conversion_check",
            "split price difference at purch fx": "split_price_difference_at_purch_fx",
            "fx impact check": "fx_impact_check",
        }
    )

    text_cols = excel_df_column_renamed.select_dtypes(
        include=["object"]
    ).columns
    excel_df_column_renamed[text_cols] = excel_df_column_renamed[
        text_cols
    ].replace({r"[\r\n]+": " "}, regex=True)

    assert srm_item_cost_local_path is not None
    cost_csv_path = srm_item_cost_local_path.with_suffix(
        division.COMPRESSED_CSV
    )
    excel_df_column_renamed.to_csv(
        cost_csv_path, index=False, compression="gzip"
    )
    context.log.info(f"srm item cost gziped file path {cost_csv_path}")
    return cost_csv_path


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=_PARTITIONS_DEF,
    deps=[dagster.AssetKey("srm_item_cost_gzipped")],
)
def copy_srm_item_cost_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Copy gzipped file to S3."""

    source_file = context.run.tags.get("srm_item_cost_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'srm_item_cost_source_file'."
        )

    local_excel_path = _DOWNLOAD_DIR / source_file
    gzipped_path = local_excel_path.with_suffix(division.COMPRESSED_CSV)

    if not gzipped_path.exists():
        raise FileNotFoundError(
            f"Expected gzipped CSV not found: {gzipped_path}"
        )

    s3_key = posixpath.join(_S3_DIR, gzipped_path.name)
    s3_dir_path = SimpleNamespace(path=s3_key)

    utils.upload_file_to_s3(
        s3_resource,
        cast("division.FileDef", s3_dir_path),
        cast(pathlib.Path, gzipped_path),
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_PARTITIONS_DEF,
    deps=[copy_srm_item_cost_s3_bucket],
)
def load_srm_item_cost_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Ingest data in a Snowflake table (file already uploaded to S3)."""

    source_file = context.run.tags.get("srm_item_cost_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'srm_item_cost_source_file'."
        )

    gz_name = (
        (_DOWNLOAD_DIR / source_file).with_suffix(division.COMPRESSED_CSV).name
    )

    object.__setattr__(
        DATA_SET_DEF, "path", PurePosixPath(DATA_SET_DEF.path.as_posix())
    )

    partition_def = SimpleNamespace(path_relative_to_data_set=gz_name)
    partition_def = cast("division.PartitionDef", partition_def)  # type: ignore[assignment]

    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, DATA_SET_DEF, connection
        )

        snowflake_client.create_table_declare_schema()

        snowflake_client.copy_file_into_table(
            gz_name,
            cast(division.PartitionDef, partition_def),
            local_file_path=_DOWNLOAD_DIR / gz_name,
        )


@dagster.asset(
    deps=[load_srm_item_cost_snowflake_table],
    automation_condition=dagster.AutomationCondition.eager(),
)
def srm_item_cost_dbt_refresh_trigger(
    context: dagster.AssetExecutionContext,
) -> None:
    """Triggers the DBT refresh job after the Snowflake table is updated."""
    # prod job id: 1029968
    # test job id: 1029966
    job_id = (
        "1029968"
        if env_id.environment == env_id.Environment.PROD
        else "1029966"
    )
    dbt.trigger_dbt_job_run(context, job_id)
