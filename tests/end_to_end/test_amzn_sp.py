"""In this module are end-to-end tests ...

for the package `amzn_sp`.
"""

from typing import Final

import pytest
import snowflake.connector

import dagster
from sharkninja import definitions
from sharkninja.amzn_sp import _account_info, _constants, _sp_api
from sharkninja.amzn_sp.assets import _common as assets_common
from sharkninja.amzn_sp.assets import (
    inventory_by_asin_daily,
    inventory_by_asin_hourly,
    sales_by_asin_daily,
    sales_by_asin_hourly,
    sales_by_zip,
    traffic_by_asin_daily,
    traffic_by_asin_hourly,
)
from sharkninja.common import utils
from tests.end_to_end import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_PRIMARY_KEY: Final = (
    _constants.DATE,
    _constants.ACCOUNT,
    assets_common.DISTRIBUTOR_VIEW,
    assets_common.ASIN,
)
_HOURLY_PRIMARY_KEY: Final = (
    _constants.ACCOUNT,
    assets_common.ASIN,
    utils.to_snake_case(assets_common._START_TIME),
)


@pytest.fixture(autouse=True, scope="module")
def use_amzn_sp_schema(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Sets the Snowflake schema for the tests."""
    _common.set_schema(snowflake_cursor, _constants.AMZN_SP)


@pytest.fixture(autouse=True)
def generate_1_report(monkeypatch: pytest.MonkeyPatch) -> None:
    """Modifies loop variables, so only one report is generated."""
    monkeypatch.setattr(
        assets_common._account_info,
        "ACCOUNTS",
        _account_info.ACCOUNTS[:1],
    )
    monkeypatch.setattr(
        assets_common._sp_api,
        "DistributorView",
        (_sp_api.DistributorView.MANUFACTURING,),
    )


def test_sales_daily_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the sales job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, sales_by_asin_daily._DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    sales_job = definitions.defs.get_job_def("amzn_sp_sales_by_asin_daily")
    for _ in range(2):
        result = sales_job.execute_in_process(
            partition_key=dagster.MultiPartitionKey(
                {
                    _constants.DATE: "2025-06-04",
                    _constants.ACCOUNT: "us",
                }
            ),
            resources=definitions.defs.resources,
        )
        assert result.success
    table_handler.assert_table_has_expected_count(620, _PRIMARY_KEY)


def test_inventory_daily_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the inventory job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, inventory_by_asin_daily._DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    inventory_job = definitions.defs.get_job_def(
        "amzn_sp_inventory_by_asin_daily"
    )
    for _ in range(2):
        result = inventory_job.execute_in_process(
            partition_key=dagster.MultiPartitionKey(
                {
                    _constants.DATE: "2025-06-11",
                    _constants.ACCOUNT: "us",
                }
            ),
            resources=definitions.defs.resources,
        )
        assert result.success
    table_handler.assert_table_has_expected_count(765, _PRIMARY_KEY)


def test_traffic_daily_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the daily traffic job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, traffic_by_asin_daily._DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("amzn_sp_traffic_by_asin_daily")
    for _ in range(2):
        result = job.execute_in_process(
            partition_key=dagster.MultiPartitionKey(
                {
                    _constants.DATE: "2025-06-25",
                    _constants.ACCOUNT: "us",
                }
            ),
            resources=definitions.defs.resources,
        )
        assert result.success
    table_handler.assert_table_has_expected_count(
        1_052,
        (
            _constants.DATE,
            _constants.ACCOUNT,
            assets_common.ASIN,
        ),
    )


def test_sales_hourly_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the hourly sales job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, sales_by_asin_hourly._DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("amzn_sp_sales_by_asin_hourly")
    for _ in range(2):
        result = job.execute_in_process(
            partition_key="2026-01-12-14:00",
            resources=definitions.defs.resources,
        )
        assert result.success
    table_handler.assert_table_has_expected_count(249, _HOURLY_PRIMARY_KEY)


def test_inventory_hourly_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the hourly inventory job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, inventory_by_asin_hourly._DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("amzn_sp_inventory_by_asin_hourly")
    for _ in range(2):
        result = job.execute_in_process(
            partition_key="2026-01-12-03:00",
            resources=definitions.defs.resources,
        )
        assert result.success
    table_handler.assert_table_has_expected_count(357, _HOURLY_PRIMARY_KEY)


def test_traffic_hourly_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the hourly traffic job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, traffic_by_asin_hourly._DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("amzn_sp_traffic_by_asin_hourly")
    for _ in range(2):
        result = job.execute_in_process(
            partition_key="2026-01-11-20:00",
            resources=definitions.defs.resources,
        )
        assert result.success
    table_handler.assert_table_has_expected_count(539, _HOURLY_PRIMARY_KEY)


def test_sales_by_zip_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the sales by ZIP Code job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, sales_by_zip.DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("amzn_sp_sales_by_zip")
    for _ in range(2):
        result = job.execute_in_process(
            partition_key=dagster.MultiPartitionKey(
                {
                    _constants.DATE: "2026-01-07",
                    _constants.ACCOUNT: "us",
                }
            ),
            resources=definitions.defs.resources,
        )
        assert result.success
    table_handler.assert_table_has_expected_count(
        24_602,
        _PRIMARY_KEY + ("ship_to_zip_code",),
    )
