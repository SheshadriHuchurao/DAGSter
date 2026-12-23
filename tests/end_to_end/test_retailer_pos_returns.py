"""End-to-end tests for `retailer_pos_returns`."""

import dataclasses
import shutil
from typing import Final

import pytest
import snowflake.connector

import dagster
from sharkninja import definitions
from sharkninja.retailer_pos_returns import _constants
from sharkninja.retailer_pos_returns.assets import _common as assets_common
from sharkninja.retailer_pos_returns.assets import (
    costco,
    costco_ca,
    costco_us,
    ctc,
    home_depot,
    sams_club,
    target,
    walmart_canada,
    walmart_us,
)
from tests.end_to_end import _common

# pylint: disable=protected-access
_COMMON_PRIMARY_KEY: Final = ("_file_name", "_source_row_number")
_WALMART_US_EXPECTED_ROW_COUNT: Final = 13_720
_HOME_DEPOT_EXPECTED_ROW_COUNT: Final = 47
_SAMS_CLUB_EXPECTED_ROW_COUNT: Final = 24_322
_CTC_EXPECTED_ROW_COUNT: Final = 12_415


@pytest.fixture(autouse=True, scope="module")
def use_retailer_pos_returns_schema(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Sets the Snowflake schema for the tests."""
    _common.set_schema(snowflake_cursor, _constants.DOMAIN)


@pytest.mark.parametrize(
    "file_name,expected_notice_row_count,expected_item_row_count",
    [
        ("26-4 Consolidated.csv", 5_400, 18_646),
        ("26-9 Costco US Consolidated.xlsx", 7_034, 24_693),
    ],
)
def test_costco_us(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
    file_name: str,
    expected_notice_row_count: int,
    expected_item_row_count: int,
) -> None:
    """Tests the Costco US job."""
    _run_costco_job_and_assert_counts(
        _CostcoJobTestConfig(
            snowflake_cursor=snowflake_cursor,
            file_name=file_name,
            expected_notice_row_count=expected_notice_row_count,
            expected_item_row_count=expected_item_row_count,
            costco_config=costco_us.config,
        ),
    )


@pytest.mark.parametrize(
    "file_name,expected_notice_row_count,expected_item_row_count",
    [
        ("25-3 Costco CA Consolidated.xlsx", 6_961, 12_195),
        ("26-8 Consolidated.xlsx", 8_906, 14_027),
    ],
)
def test_costco_ca(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
    file_name: str,
    expected_notice_row_count: int,
    expected_item_row_count: int,
) -> None:
    """Tests the Costco CA job."""
    _run_costco_job_and_assert_counts(
        _CostcoJobTestConfig(
            snowflake_cursor=snowflake_cursor,
            file_name=file_name,
            expected_notice_row_count=expected_notice_row_count,
            expected_item_row_count=expected_item_row_count,
            costco_config=costco_ca.config,
        ),
    )


@pytest.mark.parametrize(
    "file_name,expected_row_count",
    [
        ("26-10 WM CA.xls.xlsx", 494),
        ("25-12 WM CA.xlsx", 523),
    ],
)
def test_walmart_canada(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
    file_name: str,
    expected_row_count: int,
) -> None:
    """Tests the Walmart Canada job."""
    shutil.rmtree(assets_common.DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(
        snowflake_cursor,
        walmart_canada.config.data_set_name,
    )
    table_handler.drop_table()
    job_name = f"{_constants.DOMAIN}_{walmart_canada.config.data_set_name}"
    job = definitions.defs.get_job_def(job_name)
    assert walmart_canada.config.partitions_def.name
    with dagster.instance_for_test() as dagster_instance:
        dagster_instance.add_dynamic_partitions(
            partitions_def_name=walmart_canada.config.partitions_def.name,
            partition_keys=[file_name],
        )
        result = job.execute_in_process(
            instance=dagster_instance,
            partition_key=file_name,
            resources=definitions.defs.resources,
        )
    assert result.success
    table_handler.assert_table_has_expected_count(
        expected_row_count,
        _COMMON_PRIMARY_KEY,
    )


def test_walmart_us(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the Walmart US job."""
    shutil.rmtree(assets_common.DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(
        snowflake_cursor,
        walmart_us.config.data_set_name,
    )
    table_handler.drop_table()
    file_name: Final = "26-09 WM US.xlsx"
    job_name = f"{_constants.DOMAIN}_{walmart_us.config.data_set_name}"
    job = definitions.defs.get_job_def(job_name)
    assert walmart_us.config.partitions_def.name
    with dagster.instance_for_test() as dagster_instance:
        dagster_instance.add_dynamic_partitions(
            partitions_def_name=walmart_us.config.partitions_def.name,
            partition_keys=[file_name],
        )
        result = job.execute_in_process(
            instance=dagster_instance,
            partition_key=file_name,
            resources=definitions.defs.resources,
        )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _WALMART_US_EXPECTED_ROW_COUNT,
        _COMMON_PRIMARY_KEY,
    )


def test_home_depot(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the Home Depot job."""
    shutil.rmtree(assets_common.DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(
        snowflake_cursor,
        home_depot.config.data_set_name,
    )
    table_handler.drop_table()
    file_name: Final = "26-9.xlsx"
    job_name = f"{_constants.DOMAIN}_{home_depot.config.data_set_name}"
    job = definitions.defs.get_job_def(job_name)
    assert home_depot.config.partitions_def.name
    with dagster.instance_for_test() as dagster_instance:
        dagster_instance.add_dynamic_partitions(
            partitions_def_name=home_depot.config.partitions_def.name,
            partition_keys=[file_name],
        )
        result = job.execute_in_process(
            instance=dagster_instance,
            partition_key=file_name,
            resources=definitions.defs.resources,
        )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _HOME_DEPOT_EXPECTED_ROW_COUNT,
        _COMMON_PRIMARY_KEY,
    )


@pytest.mark.parametrize(
    "file_name,expected_row_count",
    [
        ("26-10.csv", 421),
        ("26-8.csv", 379),
        ("26-6.csv", 370),
    ],
)
def test_target(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
    file_name: str,
    expected_row_count: int,
) -> None:
    """Tests the Target job."""
    shutil.rmtree(assets_common.DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(
        snowflake_cursor,
        target.config.data_set_name,
    )
    table_handler.drop_table()
    job_name = f"{_constants.DOMAIN}_target"
    job = definitions.defs.get_job_def(job_name)
    assert target.config.partitions_def.name
    with dagster.instance_for_test() as dagster_instance:
        dagster_instance.add_dynamic_partitions(
            partitions_def_name=target.config.partitions_def.name,
            partition_keys=[file_name],
        )
        result = job.execute_in_process(
            instance=dagster_instance,
            partition_key=file_name,
            resources=definitions.defs.resources,
        )
    assert result.success
    table_handler.assert_table_has_expected_count(
        expected_row_count,
        _COMMON_PRIMARY_KEY,
    )


@dataclasses.dataclass(frozen=True)
class _CostcoJobTestConfig:
    """Configuration for a Costco end-to-end job test."""

    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor
    file_name: str
    expected_notice_row_count: int
    expected_item_row_count: int
    costco_config: costco.Config


def _run_costco_job_and_assert_counts(config: _CostcoJobTestConfig) -> None:
    """Runs a Costco job and checks its output row counts."""
    shutil.rmtree(assets_common.DOWNLOAD_DIR, ignore_errors=True)
    notice_table_handler = _common.TableHandler(
        config.snowflake_cursor,
        f"{costco.COSTCO}_{config.costco_config._country_code}_deduction_notices",
    )
    notice_table_handler.drop_table()
    item_table_handler = _common.TableHandler(
        config.snowflake_cursor,
        f"{costco.COSTCO}_{config.costco_config._country_code}_items",
    )
    item_table_handler.drop_table()
    job_name = (
        f"{_constants.DOMAIN}_costco_{config.costco_config._country_code}"
    )
    job = definitions.defs.get_job_def(job_name)
    assert config.costco_config.partitions_def.name
    with dagster.instance_for_test() as dagster_instance:
        dagster_instance.add_dynamic_partitions(
            partitions_def_name=config.costco_config.partitions_def.name,
            partition_keys=[config.file_name],
        )
        result = job.execute_in_process(
            instance=dagster_instance,
            partition_key=config.file_name,
            resources=definitions.defs.resources,
        )
    assert result.success
    notice_table_handler.assert_table_has_expected_count(
        config.expected_notice_row_count,
        (costco._FILE_NAME, costco._START_ROW_NUMBER),
    )
    item_table_handler.assert_table_has_expected_count(
        config.expected_item_row_count,
        (
            costco._FILE_NAME,
            costco._NOTICE_START_ROW_NUMBER,
            costco._ITEM_ROW_NUMBER,
        ),
    )


def test_sams_club(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the Sam's Club job."""
    shutil.rmtree(assets_common.DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(
        snowflake_cursor,
        sams_club.config.data_set_name,
    )
    table_handler.drop_table()
    file_name: Final = "26-10 YTD.xlsx"
    job_name = f"{_constants.DOMAIN}_{sams_club.config.data_set_name}"
    job = definitions.defs.get_job_def(job_name)
    assert sams_club.config.partitions_def.name
    with dagster.instance_for_test() as dagster_instance:
        dagster_instance.add_dynamic_partitions(
            partitions_def_name=sams_club.config.partitions_def.name,
            partition_keys=[file_name],
        )
        result = job.execute_in_process(
            instance=dagster_instance,
            partition_key=file_name,
            resources=definitions.defs.resources,
        )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _SAMS_CLUB_EXPECTED_ROW_COUNT,
        _COMMON_PRIMARY_KEY,
    )


def test_ctc(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the CTC job."""
    shutil.rmtree(assets_common.DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(
        snowflake_cursor,
        ctc.config.data_set_name,
    )
    table_handler.drop_table()
    file_name: Final = "26-10 YTD.xlsx"
    job_name = f"{_constants.DOMAIN}_{ctc.config.data_set_name}"
    job = definitions.defs.get_job_def(job_name)
    assert ctc.config.partitions_def.name
    with dagster.instance_for_test() as dagster_instance:
        dagster_instance.add_dynamic_partitions(
            partitions_def_name=ctc.config.partitions_def.name,
            partition_keys=[file_name],
        )
        result = job.execute_in_process(
            instance=dagster_instance,
            partition_key=file_name,
            resources=definitions.defs.resources,
        )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _CTC_EXPECTED_ROW_COUNT,
        _COMMON_PRIMARY_KEY,
    )
