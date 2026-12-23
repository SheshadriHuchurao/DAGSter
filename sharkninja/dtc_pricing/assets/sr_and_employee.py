"""This module copies suggested retail (SR) prices and employee sale prices."""

import pathlib
import types
from typing import Final

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, utils
from sharkninja.dtc_pricing import _constants, _geography
from sharkninja.dtc_pricing.assets import _common

_DATA_SET_DEF: Final = division.UnpartitionedDataSetDef(
    _constants.DTC_PRICING,
    "sr_and_employee",
)
_RAW_FILE_PATH: Final = (
    _constants.TMP_DIR / _constants.SR_AND_EMPLOYEE_RAW_FILE_NAME
)
_ID_VARS: Final = (_constants.SITE_SKU,)
_COUNTRIES: Final = (
    _geography.UNITED_STATES,
    _geography.CANADA,
    _geography.MEXICO,
)
_SRP_COLS: Final = tuple(f"{c.code}-SRP" for c in _COUNTRIES)
_EMP_COLS: Final = tuple(f"{c.code}-EMP-SRP" for c in _COUNTRIES)
_CURRENCY_MAPPING: Final = types.MappingProxyType(
    {c.code: c.currency for c in _COUNTRIES}
)
_SUGGESTED_RETAIL_PRICE: Final = "SUGGESTED_RETAIL_PRICE"
_EMPLOYEE_SALE_PRICE: Final = "EMPLOYEE_SALE_PRICE"
_SRP_SOURCE: Final = "SRP_SOURCE"
_EMP_SOURCE: Final = "EMP_SOURCE"
_GZIPPED_FILE_PATH: Final = _constants.TMP_DIR / _DATA_SET_DEF.path.name


@dagster.asset(
    compute_kind=constants.S3,
)
def dtc_pricing_sr_and_employee_local(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> pathlib.Path:
    """A raw price file on the local file system."""
    _constants.TMP_DIR.mkdir(exist_ok=True)
    context.log.info(
        "Downloading `s3://%s/%s` to `%s`",
        _constants.S3_BUCKET,
        _constants.SR_AND_EMPLOYEE_S3_KEY,
        _RAW_FILE_PATH,
    )
    s3_client = s3_resource.get_client()
    s3_client.download_file(
        Bucket=_constants.S3_BUCKET,
        Key=_constants.SR_AND_EMPLOYEE_S3_KEY,
        Filename=str(_RAW_FILE_PATH),
    )
    return _RAW_FILE_PATH


@dagster.asset(
    ins={"raw_file_path": dagster.AssetIn("dtc_pricing_sr_and_employee_local")}
)
def dtc_pricing_sr_and_employee_gzipped(
    context: dagster.AssetExecutionContext,
    raw_file_path: pathlib.Path,
) -> pathlib.Path:
    """A price file gzipped."""
    df = pd.read_csv(raw_file_path, dtype={_constants.SKU: str})
    renamed = df.rename(columns={_constants.SKU: _constants.SITE_SKU})
    srp_long = renamed.melt(
        id_vars=_ID_VARS,
        value_vars=_SRP_COLS,
        var_name=_SRP_SOURCE,
        value_name=_SUGGESTED_RETAIL_PRICE,
    )
    _add_country_column(srp_long, _SRP_SOURCE)
    emp_long = renamed.melt(
        id_vars=_ID_VARS,
        value_vars=_EMP_COLS,
        var_name=_EMP_SOURCE,
        value_name=_EMPLOYEE_SALE_PRICE,
    )
    _add_country_column(emp_long, _EMP_SOURCE)
    merged = pd.merge(
        srp_long.drop(columns=[_SRP_SOURCE]),
        emp_long.drop(columns=[_EMP_SOURCE]),
        on=_ID_VARS + (_common.COUNTRY,),
        how="outer",
    )
    merged[_common.CURRENCY_CODE] = merged[_common.COUNTRY].map(
        _CURRENCY_MAPPING
    )
    rearranged = merged[
        [
            _constants.SITE_SKU,
            _common.COUNTRY,
            _common.CURRENCY_CODE,
            _SUGGESTED_RETAIL_PRICE,
            _EMPLOYEE_SALE_PRICE,
        ]
    ]
    context.log.info("Writing gzipped file to `%s`", _GZIPPED_FILE_PATH)
    rearranged.to_csv(_GZIPPED_FILE_PATH, index=False, compression="gzip")
    return _GZIPPED_FILE_PATH


@dagster.asset(
    compute_kind=constants.S3,
    ins={
        "gzipped_file_path": dagster.AssetIn(
            "dtc_pricing_sr_and_employee_gzipped"
        )
    },
)
def dtc_pricing_sr_and_employee_in_s3_bucket(
    s3_resource: s3.S3Resource,
    gzipped_file_path: pathlib.Path,
) -> None:
    """A price file in an S3 bucket."""
    utils.upload_file_to_s3(
        s3_resource,
        _DATA_SET_DEF,
        gzipped_file_path,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[dtc_pricing_sr_and_employee_in_s3_bucket],
)
def dtc_pricing_sr_and_employee_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """A price file's contents in a Snowflake table."""
    _common.copy_into_snowflake_table(
        context, s3_resource, snowflake, _DATA_SET_DEF
    )


def _add_country_column(df: pd.DataFrame, source_col_name: str) -> None:
    """Adds a COUNTRY column to the given DataFrame."""
    df[_common.COUNTRY] = df[source_col_name].str.split("-").str[0]
