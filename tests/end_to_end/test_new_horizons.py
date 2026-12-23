"""In this module are end-to-end tests for the package `new_horizons`."""

import shutil
from typing import Final, Optional

import pytest
import snowflake.connector

from sharkninja import definitions
from sharkninja.new_horizons import _constants
from sharkninja.new_horizons.assets import main
from tests.end_to_end import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.fixture(autouse=True, scope="module")
def use_new_horizons_schema(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Sets the Snowflake schema for the tests."""
    _common.set_schema(snowflake_cursor, _constants.NEW_HORIZONS)


@pytest.mark.parametrize(
    "file_name,expected_row_count,primary_key",
    [
        [
            "NewHorizonCustOpenOrderShipmentWK.zip",
            639_802,
            None,
        ],
        [
            "NewHorizonCustomers.zip",
            1_685,
            None,
        ],
        [
            "NewHorizonDomesticPO.zip",
            389,
            None,
        ],
        [
            _constants.INV_FILE_NAME,
            18_579,
            ("item_code", "org_code", '"subStatus"'),
        ],
        [
            "NewHorizonItems.zip",
            43_936,
            None,
        ],
        [
            "NewHorizonOpenPO.zip",
            9_628,
            (
                "item",
                "whs",
                "eta_date",
                "trans_number",
                "cust_supplier_conf_no",
                "incoming_units",
                '"PO_ETD_Date"',
            ),
        ],
        [
            "NewHorizonShipTo.zip",
            232,
            ("whs",),
        ],
    ],
)
def test_pipeline(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
    file_name: str,
    expected_row_count: int,
    primary_key: Optional[tuple[str, ...]],
) -> None:
    """Tests a New Horizons pipeline."""
    shutil.rmtree(main._DOWNLOAD_DIR, ignore_errors=True)
    pk = f"{_constants.TO_SNOWFLAKE}/{file_name}"
    data_set_def = main._define_data_set(pk)
    table_handler = _common.TableHandler(
        snowflake_cursor, data_set_def.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("new_horizons")
    for _ in range(2):
        # Execute the job twice to verify that rows are overwritten.
        result = job.execute_in_process(
            partition_key=pk, resources=definitions.defs.resources
        )
        assert result.success
    table_handler.assert_table_has_expected_count(
        expected_row_count, primary_key
    )


def test_number_precision(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests that the precision for columns having the type `NUMBER` is high."""
    data_set_def = main._define_data_set(_constants.INV_FILE_NAME)
    table_handler = _common.TableHandler(
        snowflake_cursor, data_set_def.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("new_horizons")
    result = job.execute_in_process(
        partition_key=_constants.INV_FILE_NAME,
        resources=definitions.defs.resources,
    )
    assert result.success
    # The code passes this test if the update statement does not raise
    # an error.
    snowflake_cursor.execute(
        f"UPDATE {data_set_def.data_set_name} SET UNITS_ON_HAND = 1000000001;"
    )


def test_test_to_test(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests that a file in the test directory is copied to the test schema."""
    _common.set_schema(snowflake_cursor, _constants.NEW_HORIZONS_TEST)
    a_partition_key: Final = (
        "NewHorizons_SNDW_to_Snowflake_Test/NewHorizonShipTo.zip"
    )
    data_set_def = main._define_data_set(a_partition_key)
    table_handler = _common.TableHandler(
        snowflake_cursor, data_set_def.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("new_horizons")
    result = job.execute_in_process(
        partition_key=a_partition_key,
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(24, ("whs",))
