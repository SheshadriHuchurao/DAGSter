"""In this module is an end-to-end test for the package `dtc_pricing`."""

import datetime
import io
import os
import pathlib
import shutil
import types
import xml.etree.ElementTree as element_tree
from collections.abc import Mapping
from typing import Final

import office365
import pandas as pd
import paramiko
import pytest
import requests
import snowflake.connector
import xmlschema

import dagster
from sharkninja import definitions
from sharkninja.common import sftp, share_point, timestamp_utils
from sharkninja.dtc_pricing import _config, _constants, _price_books
from sharkninja.dtc_pricing.assets import _common as assets_common
from sharkninja.dtc_pricing.assets import promo, sr_and_employee
from tests.common import dtc_pricing as dtc_test_utils
from tests.end_to_end import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_TEST_FOLDER: Final = "data_eng_testing"
_NAME_SPACE_ALIAS: Final = "pb"
_NAME_SPACE_MAPPING: Final = {_NAME_SPACE_ALIAS: _price_books._NAME_SPACE}
_COUNTRY_MAPPING: Final = types.MappingProxyType(
    {country.code: country for country in promo._COUNTRIES}
)
_PROMO_PRIMARY_KEY: Final = (
    _constants.SITE_SKU,
    assets_common.COUNTRY,
    promo._ONLINE_FROM,
    "_loaded_at",
)
_SR_AND_EMPLOYEE_PRIMARY_KEY: Final = (
    _constants.SITE_SKU,
    assets_common.COUNTRY,
    "_loaded_at",
)

# This expected row count is based on current production data. It will likely
# need to be updated frequently.
_SR_AND_EMPLOYEE_EXPECTED_ROW_COUNT: Final = 50_391


@pytest.fixture(autouse=True)
def reset() -> None:
    """Resets the development environment before each test."""
    shutil.rmtree(_constants.TMP_DIR, ignore_errors=True)


@pytest.mark.parametrize(
    "promo_config,expected_row_count",
    # The expected row counts are based on current production data. They will
    # likely need to be updated frequently.
    [
        (
            _config.PromoConfig(
                year=2026,
                destinations=[
                    _config.Destination.SHARE_POINT,
                    _config.Destination.SNOWFLAKE,
                ],
            ),
            5_955,
        ),
        (
            _config.PromoConfig(
                year=2027,
                destinations=[
                    _config.Destination.SHARE_POINT,
                    _config.Destination.SNOWFLAKE,
                ],
            ),
            5_750,
        ),
        (
            _config.PromoConfig(
                year=2027,
                destinations=[
                    _config.Destination.SHARE_POINT,
                ],
            ),
            5_750,
        ),
    ],
)
def test_promo_job(
    tmp_path: pathlib.Path,
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
    promo_config: _config.PromoConfig,
    expected_row_count: int,
) -> None:
    """Tests the promo job."""
    # The destination folder is altered to avoid cluttering the main
    # folders with test files.
    os.environ["DTC_DESTINATION_FOLDER"] = _TEST_FOLDER

    _common.set_schema(snowflake_cursor, _constants.DTC_PRICING)
    table_handler = _common.TableHandler(
        snowflake_cursor, promo._DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()

    resources = definitions.defs.resources
    assert isinstance(resources, Mapping)
    share_point_resource = dtc_test_utils.get_share_point_resource(resources)
    _ensure_share_point_test_folder(share_point_resource)
    _ensure_sftp_test_directories(resources)

    before = timestamp_utils.get_current_time_utc()
    _execute_job(
        "promo",
        a_run_config=_config.make_run_config(promo_config),
    )
    after = timestamp_utils.get_current_time_utc()
    duplicates_found = _inspect_share_point_outputs(
        share_point_resource, before, after, promo_config.year
    )
    if not duplicates_found:
        _inspect_sftp_output(resources, before, after, tmp_path)
        try:
            table_handler.assert_table_has_expected_count(
                expected_row_count,
                _PROMO_PRIMARY_KEY,
            )
        except snowflake.connector.errors.ProgrammingError as error:
            if _config.Destination.SNOWFLAKE in promo_config.destinations:
                raise error
            assert "'PROMO' does not exist" in str(error)


def test_sr_and_employee_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the SR and employee job."""
    _common.set_schema(snowflake_cursor, _constants.DTC_PRICING)
    table_handler = _common.TableHandler(
        snowflake_cursor, sr_and_employee._DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    _execute_job("sr_and_employee")
    table_handler.assert_table_has_expected_count(
        _SR_AND_EMPLOYEE_EXPECTED_ROW_COUNT,
        _SR_AND_EMPLOYEE_PRIMARY_KEY,
    )


def _ensure_share_point_test_folder(
    share_point_resource: share_point.Resource,
) -> None:
    """Ensures the test folder exists on SharePoint."""
    general_folder_contents = share_point_resource.get_general_folder_contents(
        _constants.SHARE_POINT_SITE_NAME
    )
    try:
        share_point.get_item(general_folder_contents, _TEST_FOLDER)
    except ValueError:
        # Attempt to create the test folder only if it does not exist.
        general_folder = share_point_resource.get_general_folder(
            _constants.SHARE_POINT_SITE_NAME
        )
        general_folder.create_folder(_TEST_FOLDER).execute_query()


def _get_sftp_client(resources: Mapping[str, object]) -> paramiko.SFTPClient:
    """Returns the initialized SFTP client."""
    uninitialized = resources["dtc_na_sftp_resource"]
    assert isinstance(uninitialized, sftp.Resource)
    sftp_resource = uninitialized.process_config_and_initialize()
    assert isinstance(sftp_resource, sftp.Resource)
    return sftp_resource.get_client()


def _ensure_sftp_test_directories(resources: Mapping[str, object]) -> None:
    """Ensures the test directories exist on the SFTP server."""
    sftp_client = _get_sftp_client(resources)
    full_path = pathlib.Path(_TEST_FOLDER) / promo._SFTP_DIR
    to_create_path = pathlib.Path()
    for piece in full_path.parts:
        to_create_path = to_create_path / piece
        try:
            sftp_client.mkdir(str(to_create_path))
        except OSError:
            # The directory likely already exists.
            pass


def _execute_job(
    job_name_end: str, a_run_config: dagster.RunConfig | None = None
) -> None:
    """Runs a Dagster job."""
    job = definitions.defs.get_job_def(
        f"{_constants.DTC_PRICING}_{job_name_end}"
    )
    result = job.execute_in_process(
        resources=definitions.defs.resources, run_config=a_run_config
    )
    assert result.success


def _inspect_share_point_outputs(
    share_point_resource: share_point.Resource,
    before: datetime.datetime,
    after: datetime.datetime,
    year: int,
) -> bool:
    """Validates the SharePoint outputs generated by the job.

    Returns:
        `True` if any duplicate site SKUs were found; otherwise, `False`.
    """
    test_folder_contents = _get_share_point_test_folder_files(
        share_point_resource
    )
    duplicates_found = False
    for country in promo._COUNTRIES:
        for brand in promo._Brand:
            newest = _get_newest_brand_file_name(
                country.code, brand, test_folder_contents
            )
            _inspect_share_point_timestamp(newest, before, after)
            if newest.suffix == ".csv":
                df = _read_share_point_csv(test_folder_contents, newest)
                _validate_share_point_dataframe(df)
                if brand == promo._Brand.SHARK and year == 2026:
                    _verify_blue_cells_ignored(df)
            else:
                assert newest.suffix == ".txt"
                _validate_error_file(test_folder_contents, newest)
                duplicates_found = True
    return duplicates_found


def _inspect_sftp_output(
    resources: Mapping[str, object],
    before: datetime.datetime,
    after: datetime.datetime,
    tmp_path: pathlib.Path,
) -> None:
    """Validates the SFTP output generated by the job."""
    sftp_client = _get_sftp_client(resources)
    dir_path = pathlib.Path(f"{_TEST_FOLDER}/{promo._SFTP_DIR}")
    newest = _get_newest_sftp_file_name(sftp_client, dir_path)
    _inspect_sftp_timestamp(newest, before, after)
    local_path = _download_sftp_file(sftp_client, dir_path, newest, tmp_path)
    _check_price_books_schema(local_path)
    root = _parse_price_books(local_path)
    _validate_price_books(root)


def _get_share_point_test_folder_files(
    share_point_resource: share_point.Resource,
) -> office365.entity_collection.EntityCollection:
    """Retrieves the SharePoint test folder contents."""
    general_folder_contents = share_point_resource.get_general_folder_contents(
        _constants.SHARE_POINT_SITE_NAME
    )
    test_folder = share_point.get_item(general_folder_contents, _TEST_FOLDER)
    return test_folder.get_files().execute_query()


def _get_newest_brand_file_name(
    country_code: str,
    brand: promo._Brand,
    test_folder_contents: office365.entity_collection.EntityCollection,
) -> pathlib.Path:
    """Returns the newest file name for the provided brand."""
    names = [item.name for item in test_folder_contents]
    country_brand_file_names = [
        name
        for name in names
        if name.startswith(f"{country_code.lower()}_{brand}_nps_")
    ]
    sorted_list = sorted(
        country_brand_file_names,
        key=lambda name: name.split("_")[-1],
    )
    return pathlib.Path(sorted_list[-1])


def _inspect_share_point_timestamp(
    file: pathlib.Path,
    before: datetime.datetime,
    after: datetime.datetime,
) -> None:
    """Ensures the SharePoint file timestamp falls within the expected range."""
    raw_timestamp = file.stem.split("_")[-1]
    timestamp = datetime.datetime.strptime(
        raw_timestamp, "%Y-%m-%dT%H%M%SZ"
    ).replace(tzinfo=datetime.timezone.utc)
    assert before <= timestamp <= after


def _read_share_point_csv(
    test_folder_contents: office365.entity_collection.EntityCollection,
    file_path: pathlib.Path,
) -> pd.DataFrame:
    """Reads a SharePoint CSV into a DataFrame."""
    file = share_point.get_item(test_folder_contents, file_path.name)
    file_contents = io.BytesIO()
    file.download(file_contents).execute_query()
    file_contents.seek(0)
    return pd.read_csv(
        file_contents, parse_dates=[promo._ONLINE_FROM, promo._ONLINE_TO]
    )


def _validate_share_point_dataframe(df: pd.DataFrame) -> None:
    """Validates the structure and data types of a SharePoint DataFrame."""
    assert not df.empty
    assert not df.isna().any().any()
    assert df.shape[1] == len(promo._COLUMN_NAMES)
    assert tuple(df.columns) == tuple(promo._COLUMN_NAMES)
    assert str(df[promo._NEW_PRICE_USD].dtype) == "float64"
    for date_col in (promo._ONLINE_FROM, promo._ONLINE_TO):
        assert str(df[date_col].dtype) == "datetime64[ns]"
        assert 2025 <= df[date_col][0].year <= 2100
    assert df.shape[0] > 10


def _verify_blue_cells_ignored(df: pd.DataFrame) -> None:
    """Verifies that blue cells are ignored and other ones are not.

    This verification is fragile. It may break as folks update the Excel file.
    """
    bu3521_df = df[
        (df[_constants.SITE_SKU] == "BU3521")
        & (df[promo._ONLINE_FROM] == "2026-01-25")
    ]
    assert bu3521_df.empty
    ip1251_df = df[
        (df[_constants.SITE_SKU] == "IP1251")
        & (df[promo._ONLINE_FROM] == "2026-01-18")
    ]
    assert not ip1251_df.empty
    assert ip1251_df.shape[0] == 1
    assert ip1251_df[promo._ONLINE_TO].iloc[0] == pd.Timestamp(
        "2026-01-19 00:00:00"
    )
    assert ip1251_df[promo._NEW_PRICE_USD].iloc[0] == 349.99


def _validate_error_file(
    test_folder_contents: office365.entity_collection.EntityCollection,
    file_path: pathlib.Path,
) -> None:
    """Validates the structure of an error file."""
    file = share_point.get_item(test_folder_contents, file_path.name)
    file_contents = io.BytesIO()
    file.download(file_contents).execute_query()
    file_contents_str = file_contents.getvalue().decode("utf-8")
    assert file_contents_str.startswith("There are duplicate site SKUs:\n")
    assert "in rows" in file_contents_str


def _get_newest_sftp_file_name(
    sftp_client: paramiko.SFTPClient, dir_path: pathlib.Path
) -> str:
    """Returns the newest file name in the specified SFTP directory."""
    dir_contents = sftp_client.listdir(str(dir_path))
    sorted_dir_contents = sorted(dir_contents)
    return sorted_dir_contents[-1]


def _inspect_sftp_timestamp(
    newest: str,
    before: datetime.datetime,
    after: datetime.datetime,
) -> None:
    """Validates the timestamp embedded in the SFTP file name."""
    raw_timestamp = newest.replace("NA_Sale_Pricebooks_", "").replace(
        ".xml", ""
    )
    timestamp = datetime.datetime.strptime(
        raw_timestamp, "%Y-%m-%d_%H-%M-%S"
    ).replace(tzinfo=datetime.timezone.utc)
    assert before <= timestamp <= after


def _download_sftp_file(
    sftp_client: paramiko.SFTPClient,
    dir_path: pathlib.Path,
    newest: str,
    tmp_path: pathlib.Path,
) -> pathlib.Path:
    """Downloads the newest SFTP file and returns the local path."""
    remote_path = dir_path / newest
    local_path = tmp_path / newest
    sftp_client.get(str(remote_path), str(local_path))
    return local_path


def _check_price_books_schema(price_books_path: pathlib.Path) -> None:
    response = requests.get(
        "https://salesforcecommercecloud.github.io/b2c-dev-doc/docs/current/xsd/pricebook.xsd",
        timeout=20,
    )
    schema_definition_path = price_books_path.parent / "pricebook.xsd"
    with schema_definition_path.open("wb") as schema_file:
        schema_file.write(response.content)
    schema = xmlschema.XMLSchema(schema_definition_path)
    # The following line raises an exception if the XML file's schema is
    # invalid.
    schema.validate(price_books_path)


def _parse_price_books(local_path: pathlib.Path) -> element_tree.Element:
    """Parses the downloaded XML file and returns the root element."""
    with local_path.open() as xml_file:
        tree = element_tree.parse(xml_file)
    return tree.getroot()


def _validate_price_books(root: element_tree.Element) -> None:
    """Validates the price book XML structure."""
    assert root.tag == f"{{{_price_books._NAME_SPACE}}}pricebooks"
    price_books = root.findall(
        f"{_NAME_SPACE_ALIAS}:pricebook", _NAME_SPACE_MAPPING
    )
    for price_book in price_books:
        _validate_price_book(price_book)


def _validate_price_book(price_book: element_tree.Element) -> None:
    """Validates the header and tables of a price book element."""
    header = price_book.find(
        f"{_NAME_SPACE_ALIAS}:header", _NAME_SPACE_MAPPING
    )
    assert header is not None
    _inspect_price_book_header(header)
    price_tables = price_book.find(
        f"{_NAME_SPACE_ALIAS}:price-tables", _NAME_SPACE_MAPPING
    )
    assert price_tables is not None
    price_table_list = price_tables.findall(
        f"{_NAME_SPACE_ALIAS}:price-table", _NAME_SPACE_MAPPING
    )
    assert len(price_table_list) > 10
    _validate_price_table(price_table_list[0])


def _inspect_price_book_header(header: element_tree.Element) -> None:
    """Validates a price book header element."""
    price_book_id = header.get("pricebook-id")
    assert price_book_id
    country_code = price_book_id.split("_")[0]
    country = _COUNTRY_MAPPING[country_code]
    assert (
        price_book_id == f"{country_code}_{country.currency}_SharkNinja_Sale"
    )
    currency = header.find(
        f"{_NAME_SPACE_ALIAS}:currency", _NAME_SPACE_MAPPING
    )
    assert currency is not None
    assert currency.text == country.currency
    online_flag = header.find(
        f"{_NAME_SPACE_ALIAS}:online-flag", _NAME_SPACE_MAPPING
    )
    assert online_flag is not None
    assert online_flag.text == "true"


def _validate_price_table(price_table: element_tree.Element) -> None:
    """Validates the contents of a price table element."""
    assert price_table.get("product-id")
    for timestamp_field in ("online-from", "online-to"):
        _inspect_price_table_date(price_table, timestamp_field)
    amount = price_table.find(
        f"{_NAME_SPACE_ALIAS}:amount", _NAME_SPACE_MAPPING
    )
    assert amount is not None
    assert amount.get("quantity") == "1"
    assert amount.text
    dollar_amount = float(amount.text)
    assert 0 < dollar_amount < 100_000


def _inspect_price_table_date(
    price_table: element_tree.Element, timestamp_field: str
) -> None:
    """Validates a date field within a price table element."""
    element = price_table.find(
        f"{_NAME_SPACE_ALIAS}:{timestamp_field}", _NAME_SPACE_MAPPING
    )
    assert element is not None
    assert element.text
    timestamp = datetime.datetime.strptime(
        element.text, timestamp_utils.ZULU_FORMAT
    )
    assert 2025 <= timestamp.year <= 2100
