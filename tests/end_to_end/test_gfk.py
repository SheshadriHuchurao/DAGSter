"""In this module are end-to-end tests for the package `gfk`."""

from typing import Final

import dotenv
import pytest
import snowflake.connector

from sharkninja import definitions
from sharkninja.gfk import _constants
from sharkninja.gfk.assets import weekly
from tests.end_to_end import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.fixture(autouse=True, scope="module")
def reset_and_use_gfk_schema(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Sets the Snowflake schema for the tests."""
    snowflake_cursor.execute(f"DROP SCHEMA IF EXISTS {_constants.GFK};")
    _common.set_schema(snowflake_cursor, _constants.GFK)


@pytest.mark.usefixtures("remove_gfk_csv_files")
def test_weekly(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the weekly pipeline."""
    dotenv.load_dotenv()
    job = definitions.defs.get_job_def("gfk_weekly")
    for _ in range(2):
        # Execute the job twice to verify that files are copied into Snowflake
        # tables only once.
        result = job.execute_in_process(resources=definitions.defs.resources)
        assert result.success
    brand_table_handler = _common.TableHandler(
        snowflake_cursor, weekly._BRAND_TABLE_NAME
    )
    brand_primary_key: Final = (
        "domain_product_group",
        "sda_total_types",
        "power_type_or_basket",
        "channel_or_price_band_or_shopping_mode",
        "brand",
        "country",
        "week",
    )
    brand_table_handler.assert_table_has_expected_count(
        10_047, brand_primary_key
    )
    item_table_handler = _common.TableHandler(
        snowflake_cursor, weekly._ITEM_TABLE_NAME
    )
    # There is no valid primary key for the item table. Individual files (e.g.,
    # "GFK_CUSTOMREPORT_SDA_FUSION_GB_EUROPRO_CUSTOMSALESWEEK_W22 25_ITEM.csv")
    # contain duplicate rows.
    item_table_handler.assert_table_has_expected_count(6_663)
