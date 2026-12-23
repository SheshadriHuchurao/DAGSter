"""In this module are end-to-end tests for the package `plm`."""

import shutil
from typing import Final

import pytest
import snowflake.connector

import dagster
from sharkninja import definitions
from sharkninja.common import asset_config
from sharkninja.plm import _constants
from sharkninja.plm.assets import main
from tests.end_to_end import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


_SKU_AND_COMPONENT_RELATIONS: Final = "sku_and_component_relations"


@pytest.fixture(autouse=True, scope="module")
def use_plm_schema(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Sets the Snowflake schema for the tests."""
    _common.set_schema(snowflake_cursor, _constants.PLM)


@pytest.mark.parametrize(
    "data_set_name,expected_row_count,primary_key",
    [
        [
            "sku_and_all_package_relations",
            169_047,
            ("sku_id", "item_id", "_file_name"),
        ],
        [
            "sku_and_battery_relations",
            3_579,
            ("sku_id", "battery_id", "_file_name"),
        ],
        [
            "sku_and_collateral_relations",
            72_100,
            ("sku_id", "collateral_id", "_file_name"),
        ],
        [
            _SKU_AND_COMPONENT_RELATIONS,
            544_463,
            ("sku_id", "component_id", "_file_name"),
        ],
        [
            "sku_information",
            10_974,
            ("sku_id", "_file_name"),
        ],
        [
            "sku_and_package_relations",
            38_284,
            ("sku_id", "item_id", "_file_name"),
        ],
    ],
)
def test_pipeline(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
    data_set_name: str,
    expected_row_count: int,
    primary_key: tuple[str, ...],
) -> None:
    """Tests the PLM pipeline."""
    shutil.rmtree(main._DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(snowflake_cursor, data_set_name)
    table_handler.drop_table()
    job = definitions.defs.get_job_def("plm")
    if data_set_name == _SKU_AND_COMPONENT_RELATIONS:
        # The schema changed on "2025-07-28".
        dates: tuple[str, ...] = ("2025-07-28",)
    else:
        dates = ("2025-06-27", "2025-07-04")
    for date in dates:
        file_feed_config = asset_config.FileFeedConfig(
            file_path=f"plm_team/{data_set_name}/{data_set_name}-{date}.csv"
        )
        result = job.execute_in_process(
            partition_key=data_set_name,
            run_config=dagster.RunConfig(
                {
                    "plm_local": file_feed_config,
                    "plm_snowflake_table": file_feed_config,
                }
            ),
            resources=definitions.defs.resources,
        )
        assert result.success
    table_handler.assert_table_has_expected_count(
        expected_row_count, primary_key
    )
