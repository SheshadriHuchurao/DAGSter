"""This module copies data from the promo calendar."""

import enum
import logging
import os
import pathlib
import shutil
import types
from collections.abc import Iterator
from typing import Any, Callable, Final, Union

import dagster_snowflake
import office365
import openpyxl
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import (
    constants,
    division,
    sftp,
    share_point,
    timestamp_utils,
    utils,
)
from sharkninja.dtc_pricing import (
    _config,
    _constants,
    _geography,
    _price_books,
)
from sharkninja.dtc_pricing.assets import _common, _extraction

_DATA_SET_DEF: Final = division.UnpartitionedDataSetDef(
    _constants.DTC_PRICING,
    "promo",
)
_GZIPPED_FILE_PATH: Final = _constants.TMP_DIR / _DATA_SET_DEF.path.name

_COUNTRIES: Final = (_geography.UNITED_STATES,)
_CURRENCY_MAPPING: Final = types.MappingProxyType(
    {c.code: c.currency for c in _COUNTRIES}
)

# Column names and field constants
_COLOR_TYPE: Final = "EXCEL_CELL_COLOR_TYPE"
_COLOR_RGB: Final = "EXCEL_CELL_COLOR_RGB"
_COLOR_THEME: Final = "EXCEL_CELL_COLOR_THEME"
_COLOR_TINT: Final = "EXCEL_CELL_COLOR_TINT"

_NEW_PRICE_USD: Final = "NEW_PRICE_USD"
_ONLINE_FROM: Final = "ONLINE_FROM"
_ONLINE_TO: Final = "ONLINE_TO"
_COLUMN_NAMES: Final = (
    _constants.SKU,
    _constants.SITE_SKU,
    _NEW_PRICE_USD,
    _ONLINE_FROM,
    _ONLINE_TO,
)

_SFTP_DIR: Final = "test/to_sfcc/sale/pricebooks"


class _Brand(enum.StrEnum):
    """Brand enum."""

    SHARK = "shark"
    NINJA = "ninja"


@dagster.asset
def dtc_pricing_promo_data_frames(
    context: dagster.AssetExecutionContext,
    config: _config.PromoConfig,
    share_point_resource: share_point.Resource,
) -> dict:
    """DTC promo prices in data frames.

    Returns:
        A mapping from countries to brand-specific data frames.
    """
    general_folder_contents = share_point_resource.get_general_folder_contents(
        _constants.SHARE_POINT_SITE_NAME
    )
    mapping: dict[
        _geography.Country,
        dict[
            _Brand,
            Union[pd.DataFrame, _extraction.DuplicateSiteSKUError],
        ],
    ] = {}
    for country in _COUNTRIES:
        if not country.excel_file_name_template:
            raise ValueError(
                f"No Excel file name template specified for country {country.code}"
            )
        excel_file_name = country.excel_file_name_template.substitute(
            year=config.year
        )
        context.log.info(
            f"Downloading the file `{excel_file_name}` from SharePoint"
        )
        local_excel_file_path = _download_file(
            general_folder_contents, excel_file_name
        )
        mapping[country] = {}
        for brand in _Brand:
            try:
                df = _extract_values_with_color_awareness(
                    config.year, local_excel_file_path, brand
                )
            except _extraction.DuplicateSiteSKUError as error:
                mapping[country][brand] = error
            else:
                mapping[country][brand] = df
    return mapping


@dagster.asset(
    compute_kind="sharepoint",
    output_required=False,
    ins={
        "df_mapping": dagster.AssetIn("dtc_pricing_promo_data_frames"),
    },
)
def dtc_pricing_promo_share_point(
    context: dagster.AssetExecutionContext,
    config: _config.PromoConfig,
    share_point_resource: share_point.Resource,
    df_mapping: dict,
) -> Iterator[dagster.Output[dict[_geography.Country, list[pathlib.Path]]]]:
    """DTC promo pricing CSV files on SharePoint.

    Yields:
        A mapping from countries to lists of CSV file paths.
    """
    if _config.Destination.SHARE_POINT not in config.destinations:
        context.log.info(
            "SharePoint is not in the destinations list in the config, so the"
            " price spans will not be uploaded to the SharePoint folder."
        )
        return
    context.log.info(
        "SharePoint is in the destinations list in the config, so the"
        " price spans will be uploaded to the SharePoint folder."
    )
    general_folder_contents = share_point_resource.get_general_folder_contents(
        _constants.SHARE_POINT_SITE_NAME
    )
    mapping = {}
    duplicates_detected = False
    for country, brand_to_df in df_mapping.items():
        paths = []
        for brand, df_or_error in brand_to_df.items():
            if isinstance(df_or_error, pd.DataFrame):
                file_path = _create_csv_file(df_or_error, country.code, brand)
                paths.append(file_path)
            else:
                if not isinstance(
                    df_or_error, _extraction.DuplicateSiteSKUError
                ):
                    raise TypeError(
                        "Expected a `DuplicateSiteSKUError` instance."
                    )
                context.log.error(str(df_or_error))
                context.log.error(
                    "Because of the duplicate site SKUs,"
                    " a Salesforce price book will not be generated."
                )
                file_path = _create_error_file(
                    df_or_error, country.code, brand
                )
                duplicates_detected = True
            if not isinstance(file_path, pathlib.Path):
                raise TypeError("Expected a `pathlib.Path` instance.")
            _upload_file_to_share_point(
                context.log, general_folder_contents, file_path
            )
        mapping[country] = paths
    if not duplicates_detected:
        yield dagster.Output(mapping)


# If SharePoint is not among the destinations listed in the configuration, then
# a file will also not be uploaded to the SFTP server. For now, this is fine. It
# is highly likely that no one cares if a file is uploaded to the SFTP server or
# not.
@dagster.asset(
    ins={
        "file_path_mapping": dagster.AssetIn("dtc_pricing_promo_share_point"),
    }
)
def price_books_local(
    file_path_mapping: dict[_geography.Country, list[pathlib.Path]],
) -> pathlib.Path:
    """Price-books file on the local file system."""
    return _price_books.build(_constants.TMP_DIR, file_path_mapping)


@dagster.asset(
    ins={
        "local_file_path": dagster.AssetIn("price_books_local"),
    }
)
def price_books_sftp(
    context: dagster.AssetExecutionContext,
    dtc_na_sftp_resource: sftp.Resource,
    local_file_path: pathlib.Path,
) -> None:
    """Price-books file on the SFTP server."""
    sftp_client = dtc_na_sftp_resource.get_client()
    root_destination_folder_name = os.getenv("DTC_DESTINATION_FOLDER", "")
    remote_path = (
        f"{root_destination_folder_name}/{_SFTP_DIR}/{local_file_path.name}"
    )
    context.log.info(f"Uploading a file to `{remote_path}` on the SFTP server")
    sftp_client.put(
        str(local_file_path),
        remote_path,
    )


@dagster.asset(
    output_required=False,
    ins={
        "df_mapping": dagster.AssetIn("dtc_pricing_promo_data_frames"),
    },
)
def dtc_pricing_promo_gzipped(
    context: dagster.AssetExecutionContext,
    config: _config.PromoConfig,
    df_mapping: dict,
) -> Iterator[dagster.Output[pathlib.Path]]:
    """A gzipped promo pricing file."""
    if _config.Destination.SNOWFLAKE not in config.destinations:
        context.log.info(
            "Snowflake is not in the destinations list in the config, so the"
            " price spans will not be uploaded to the Snowflake database."
        )
        return
    context.log.info(
        "Snowflake is in the destinations list in the config, so the"
        " price spans will be uploaded to the Snowflake database."
    )
    country_dfs = []
    duplicates_detected = False
    for country, brand_to_df in df_mapping.items():
        records: list[dict[str, object]] = []
        for df_or_error in brand_to_df.values():
            if isinstance(df_or_error, pd.DataFrame):
                keep = df_or_error.copy()
                keep = keep[
                    keep[_extraction.DATE].notna()
                    & keep[_extraction.NET_PRICE].notna()
                ]

                for site_sku, group in keep.groupby(_constants.SITE_SKU):
                    assert isinstance(site_sku, str)
                    records.extend(
                        _build_color_price_spans_for_site_sku(site_sku, group)
                    )
            else:
                if not isinstance(
                    df_or_error, _extraction.DuplicateSiteSKUError
                ):
                    raise TypeError(
                        "Expected a `DuplicateSiteSKUError` instance."
                    )
                duplicates_detected = True
                break
        if duplicates_detected:
            break
        country_df = pd.DataFrame(records)
        country_df[_common.COUNTRY] = country.code
        country_df[_common.CURRENCY_CODE] = _CURRENCY_MAPPING[country.code]
        country_dfs.append(country_df)
    if not duplicates_detected:
        full_df = pd.concat(country_dfs, axis=0, ignore_index=True)
        full_df[_COLOR_TYPE] = full_df[_extraction.COLOR].apply(
            lambda c: c.type
        )
        full_df[_COLOR_RGB] = full_df[_extraction.COLOR].apply(
            lambda c: _to_none(c.rgb)
        )
        full_df[_COLOR_THEME] = full_df[_extraction.COLOR].apply(
            lambda c: _to_none(c.theme)
        )
        full_df[_COLOR_TINT] = full_df[_extraction.COLOR].apply(
            lambda c: c.tint
        )
        rearranged = full_df[
            [
                _constants.SKU,
                _constants.SITE_SKU,
                _common.COUNTRY,
                _common.CURRENCY_CODE,
                _ONLINE_FROM,
                _ONLINE_TO,
                _extraction.NET_PRICE,
                _extraction.IS_BLUE,
                _COLOR_TYPE,
                _COLOR_RGB,
                _COLOR_THEME,
                _COLOR_TINT,
            ]
        ]
        rearranged.to_csv(_GZIPPED_FILE_PATH, index=False, compression="gzip")
        yield dagster.Output(_GZIPPED_FILE_PATH)


@dagster.asset(
    compute_kind=constants.S3,
    ins={"gzipped_file_path": dagster.AssetIn("dtc_pricing_promo_gzipped")},
)
def dtc_pricing_promo_in_s3_bucket(
    s3_resource: s3.S3Resource,
    gzipped_file_path: pathlib.Path,
) -> None:
    """DTC promo prices in an S3 bucket."""
    utils.upload_file_to_s3(
        s3_resource,
        _DATA_SET_DEF,
        gzipped_file_path,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[dtc_pricing_promo_in_s3_bucket],
)
def dtc_pricing_promo_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """DTC promo prices in a Snowflake table."""
    _common.copy_into_snowflake_table(
        context, s3_resource, snowflake, _DATA_SET_DEF
    )


def _download_file(
    general_folder_contents: office365.entity_collection.EntityCollection,
    share_point_file_name: str,
) -> pathlib.Path:
    """Downloads a file from the folder "Assortment and Promo".

    Args:
        general_folder_contents: The collection of items in the general
            SharePoint folder.
        share_point_file_name: The name of the file to download from SharePoint.

    Returns:
        The path to the downloaded file.
    """
    # There is likely a more elegant approach than walking down each step of the
    # folder hierarchy, but this approach works. Other attempted approaches have
    # not.
    assortment_and_promo_folder = share_point.get_item(
        general_folder_contents, _constants.ASSORTMENT_AND_PROMO
    )
    promo_folder_contents = (
        assortment_and_promo_folder.get_files().execute_query()
    )
    share_point_file = share_point.get_item(
        promo_folder_contents, share_point_file_name
    )
    _constants.TMP_DIR.mkdir(exist_ok=True)
    local_file_path = _constants.TMP_DIR / share_point_file_name
    with local_file_path.open("wb") as local_file:
        share_point_file.download(local_file).execute_query()
    return local_file_path


def _upload_file_to_share_point(
    logger: logging.Logger,
    general_folder_contents: office365.entity_collection.EntityCollection,
    file_path: pathlib.Path,
) -> None:
    now_utc = timestamp_utils.get_current_time_utc()
    timestamp = now_utc.strftime("%Y-%m-%dT%H%M%SZ")
    new_file_name = f"{file_path.stem}_{timestamp}{file_path.suffix}"
    new_file_path = file_path.parent / new_file_name
    shutil.copy(file_path, new_file_path)
    destination_folder_name = os.getenv(
        "DTC_DESTINATION_FOLDER", "SFCC Pricebooks"
    )
    logger.info(
        f"Uploading the file `{new_file_name}`"
        f" to the SharePoint folder `{destination_folder_name}`"
    )
    destination_folder = share_point.get_item(
        general_folder_contents, destination_folder_name
    )
    destination_folder.upload_file(new_file_path).execute_query()


def _create_csv_file(
    data_frame: pd.DataFrame, country_code: str, brand: _Brand
) -> pathlib.Path:
    spans = _build_price_spans_sans_some(data_frame)
    csv_path = _make_file_path(country_code, brand, ".csv")
    spans.to_csv(csv_path, index=False)
    return csv_path


def _create_error_file(
    error: _extraction.DuplicateSiteSKUError,
    country_code: str,
    brand: _Brand,
) -> pathlib.Path:
    """Creates an error file with the given message."""
    error_file_path = _make_file_path(country_code, brand, "_error.txt")
    with error_file_path.open("w") as error_file:
        error_file.write(error.args[0])
    return error_file_path


def _extract_values_with_color_awareness(
    year: int, local_excel_file_path: pathlib.Path, brand: _Brand
) -> pd.DataFrame:
    """Returns long-form rows."""
    workbook = openpyxl.load_workbook(
        str(local_excel_file_path), data_only=True
    )
    sheet_name = f"{brand.value.capitalize()} {year} NPs"
    worksheet = workbook[sheet_name]
    extractor = _extraction.Extractor(year, worksheet)
    return extractor.extract()


def _build_price_spans_sans_some(df_long: pd.DataFrame) -> pd.DataFrame:
    """Returns price spans.

    Blue and purple cells are ignored.
    """
    keep = df_long.copy()
    keep = keep[
        keep[_extraction.DATE].notna()
        & keep[_extraction.NET_PRICE].notna()
        & ~keep[_extraction.IS_BLUE]
        & ~keep[_extraction.IS_PURPLE]
    ]

    records: list[dict[str, object]] = []
    for site_sku, group in keep.groupby(_constants.SITE_SKU):
        assert isinstance(site_sku, str)
        records.extend(_build_price_spans_for_site_sku(site_sku, group))

    return pd.DataFrame(records, columns=_COLUMN_NAMES)


def _build_price_spans_for_site_sku(
    site_sku: str, group: pd.DataFrame
) -> list[dict[str, object]]:
    """Returns contiguous price spans for a single SKU."""
    return _build_spans_for_site_sku(
        site_sku,
        group,
        (_extraction.NET_PRICE,),
        _build_price_span,
    )


def _build_color_price_spans_for_site_sku(
    site_sku: str, group: pd.DataFrame
) -> list[dict[str, object]]:
    """Returns contiguous color price spans."""
    return _build_spans_for_site_sku(
        site_sku,
        group,
        (_extraction.NET_PRICE, _extraction.COLOR),
        _build_color_price_span,
    )


def _build_spans_for_site_sku(
    site_sku: str,
    group: pd.DataFrame,
    match_columns: tuple[str, ...],
    record_builder: Callable[[pd.DataFrame, str, int, int], dict[str, object]],
) -> list[dict[str, object]]:
    """Contiguous span records for a single SKU."""
    spans: list[dict[str, object]] = []
    grp_sorted = group.sort_values(_extraction.DATE)

    idx = 0
    total = group.shape[0]
    while idx < total:
        end_idx = idx + 1
        while (
            end_idx < total
            and _matches_span_values(grp_sorted, idx, end_idx, match_columns)
            and (
                grp_sorted[_extraction.DATE].iloc[end_idx]
                - grp_sorted[_extraction.DATE].iloc[end_idx - 1]
            ).days
            == 1
        ):
            end_idx += 1

        spans.append(record_builder(grp_sorted, site_sku, idx, end_idx - 1))
        idx = end_idx

    return spans


def _matches_span_values(
    grp_sorted: pd.DataFrame,
    start_idx: int,
    check_idx: int,
    match_columns: tuple[str, ...],
) -> bool:
    """Values for the span-defining columns."""
    return all(
        grp_sorted[column].iloc[check_idx]
        == grp_sorted[column].iloc[start_idx]
        for column in match_columns
    )


def _build_price_span(
    grp_sorted: pd.DataFrame,
    site_sku: str,
    start_idx: int,
    end_idx: int,
) -> dict[str, object]:
    """Builds a SKU price span."""
    return {
        _constants.SKU: grp_sorted[_constants.SKU].iloc[0],
        _constants.SITE_SKU: site_sku,
        _NEW_PRICE_USD: grp_sorted[_extraction.NET_PRICE].iloc[start_idx],
        _ONLINE_FROM: grp_sorted[_extraction.DATE].iloc[start_idx],
        _ONLINE_TO: grp_sorted[_extraction.DATE].iloc[end_idx],
    }


def _build_color_price_span(
    grp_sorted: pd.DataFrame,
    site_sku: str,
    start_idx: int,
    end_idx: int,
) -> dict[str, object]:
    """Builds a SKU price span including color details."""
    return {
        _constants.SKU: grp_sorted[_constants.SKU].iloc[0],
        _constants.SITE_SKU: site_sku,
        _extraction.NET_PRICE: grp_sorted[_extraction.NET_PRICE].iloc[
            start_idx
        ],
        _ONLINE_FROM: grp_sorted[_extraction.DATE].iloc[start_idx],
        _ONLINE_TO: grp_sorted[_extraction.DATE].iloc[end_idx],
        _extraction.IS_BLUE: grp_sorted[_extraction.IS_BLUE].iloc[start_idx],
        _extraction.COLOR: grp_sorted[_extraction.COLOR].iloc[start_idx],
    }


def _make_file_path(
    country_code: str, brand: _Brand, file_name_end: str
) -> pathlib.Path:
    return (
        _constants.TMP_DIR
        / f"{country_code.lower()}_{brand}_nps{file_name_end}"
    )


def _to_none(color_attribute: Any) -> Any:
    """Converts a color attribute to `None` if it is not set."""
    if str(color_attribute).startswith("Values must be of type"):
        return None
    return color_attribute
