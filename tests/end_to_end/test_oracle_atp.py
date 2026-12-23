"""End-to-end tests for the Oracle ATP pipeline"""

from typing import Final

import pytest
import snowflake.connector

from sharkninja import definitions
from sharkninja.oracle_atp import _constants
from tests.end_to_end import _common

_VIEW_PRIMARY_KEY: Final = ("fulfillment_order_number", "line_number")


@pytest.fixture(autouse=True, scope="module")
def use_oracle_atp_schema(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Sets the Snowflake schema for the tests."""
    _common.set_schema(snowflake_cursor, _constants.ORACLE_ATP)


@pytest.mark.parametrize(
    "table_name,expected_row_count,primary_key",
    [
        ("xxsn_ui_stock_adj_tbl", 7_686, ("record_id",)),
        (
            "vw_fo_status_combined",
            359_111,
            _VIEW_PRIMARY_KEY,
        ),
        (
            _constants.LINE_STATUS_RELATION.lower(),
            400_000,
            _VIEW_PRIMARY_KEY,
        ),
    ],
)
def test_oracle_atp_pipeline(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
    table_name: str,
    expected_row_count: int,
    primary_key: tuple[str, ...],
) -> None:
    """Tests the Oracle ATP pipeline."""
    watermark_column = (
        _constants.UPDATE_DATE
        if table_name == _constants.LINE_STATUS_RELATION.lower()
        else "last_update_date"
    )
    table_handler = _common.TableHandler(
        snowflake_cursor,
        table_name,
        condition=f"""
          where {watermark_column} >= '2026-06-16 00:00:00'
            and {watermark_column} <= '2026-06-25 00:00:00'
        """,
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def(f"oracle_atp_load_{table_name}")
    for _ in range(2):
        result = job.execute_in_process(
            partition_key="2026-06-24-18:01",
            resources=definitions.defs.resources,
        )
        assert result.success
    table_handler.assert_table_has_expected_count(
        expected_count=expected_row_count, primary_key=primary_key
    )
