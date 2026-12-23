"""Unit tests for the Northbeam Snowflake client."""

import datetime
import tempfile
from unittest import mock

from sharkninja.northbeam import _constants, _snowflake

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_MODIFIED_AFTER = datetime.datetime(2026, 10, 12, 16, 30, tzinfo=datetime.UTC)


def _orders_query(max_orders: int | None = None) -> str:
    """The SQL text that the client runs for a run's bounds."""
    connection = mock.MagicMock()
    cursor = connection.cursor.return_value
    cursor.fetchmany.return_value = []
    client = _snowflake.Client(mock.MagicMock(), connection)
    with tempfile.TemporaryFile() as spool:
        assert not list(
            client.stream_orders(spool, _MODIFIED_AFTER, max_orders).batches
        )
    return str(cursor.execute.call_args.args[0])


def test_stream_orders_reads_in_request_sized_batches() -> None:
    """Each batch from Snowflake becomes one request to Northbeam."""
    connection = mock.MagicMock()
    cursor = connection.cursor.return_value
    cursor.fetchmany.side_effect = [[("{}", "2026-10-12T00:00:00Z")], []]
    client = _snowflake.Client(mock.MagicMock(), connection)

    with tempfile.TemporaryFile() as spool:
        result = client.stream_orders(spool, _MODIFIED_AFTER)
        batches = list(result.batches)

    assert batches == [[("{}", "2026-10-12T00:00:00Z")]]
    assert (result.row_count, result.batch_count) == (1, 1)
    cursor.fetchmany.assert_called_with(_constants.ORDERS_PER_REQUEST)
    cursor.close.assert_called_once()


def test_client_names_the_domain_schema() -> None:
    """The client creates no objects, so the schema is only the domain."""
    client = _snowflake.Client(mock.MagicMock(), mock.MagicMock())

    assert client._schema_name == str(_constants.DOMAIN)


def test_orders_query_targets_changed_orders() -> None:
    """The query reads the share for orders changed at or after the bound."""
    query = _orders_query()

    assert _constants.SOURCE_TABLE in query
    assert (
        "modified_at >= '2026-10-12T16:30:00.000000Z'::TIMESTAMP_TZ" in query
    )
    assert f"'{_constants.HISTORY_START_DATE}'::DATE" in query
    assert f"'{_constants.TIMEZONE}'" in query
    assert "LIMIT NULL" in query
    assert "{" not in query


def test_orders_query_keeps_bad_rows_visible() -> None:
    """A malformed timestamp fails the query. A missing timestamp and an order
    without products stay, so the export fails on them by name."""
    query = _orders_query()

    assert "to_timestamp_tz(time_of_purchase)" in query
    assert "try_to_timestamp_tz" not in query
    assert "time_of_purchase IS NULL" in query
    assert "LEFT JOIN merged_products AS p" in query


def test_orders_query_limits_a_sample_run() -> None:
    """A sample keeps the newest orders before the aggregates read them."""
    query = _orders_query(20)

    assert "ORDER BY time_of_purchase DESC, order_id ASC" in query
    assert "LIMIT NULL" not in query
    assert query.index("LIMIT 20") < query.index("product_lines AS (")


def test_orders_query_maps_the_contract_corrections() -> None:
    """The query renames the hashed email and repairs the country codes."""
    query = _orders_query()

    assert "'hashed_customer_email', o.customer_email" in query
    assert "'US', 'USA'" in query
    assert "'CA', 'CAN'" in query
    assert "array_distinct(o.order_tags)" in query
    assert "'refund_cost', r.refund_cost" in query


def test_orders_query_maps_every_code_that_the_export_accepts() -> None:
    """Each accepted alpha-3 code has a mapping in the query."""
    query = _orders_query()

    for code in _constants.COUNTRY_CODES:
        assert f"'{code}'" in query


def test_orders_query_leaves_out_empty_address_fields() -> None:
    """The contract rejects an empty address1 or city, so the query omits it."""
    query = _orders_query()

    for field in ("address1", "address2", "city"):
        assert (
            f"trim(o.customer_shipping_address:{field}::STRING), ''" in query
        )


def test_orders_query_prefers_the_shares_refund_cost() -> None:
    """``refund_cost`` comes from the share, with ``refund_amount`` as the
    fallback."""
    query = _orders_query()

    assert "refund.value:refund_cost::FLOAT" in query
    assert "refund.value:refund_amount::FLOAT" in query
    assert "coalesce(" in query


def test_orders_query_collapses_repeated_product_ids() -> None:
    """Both arrays group by product id so no order repeats one."""
    query = _orders_query()

    assert query.count("GROUP BY order_id, product_id") == 2
    # The merged unit price keeps the order's revenue unchanged.
    assert "line_revenue / nullif(quantity, 0)" in query


def test_orders_query_keeps_a_missing_line_value_missing() -> None:
    """SUM skips a NULL, so each merged value is NULL when a line lacks it."""
    query = _orders_query()

    assert (
        query.count("iff(count(quantity) = count(*), sum(quantity), NULL)")
        == 2
    )
    for column, merge in (
        ("revenue", "sum"),
        ("refund_amount", "sum"),
        ("refund_cost", "sum"),
        ("refund_made_at", "max"),
    ):
        assert f"count({column}) = count(*), {merge}({column}), NULL" in query


def test_orders_query_drops_refunds_of_unlisted_products() -> None:
    """A refund of a product the order does not list, such as SHIPPING, is
    not sent. Northbeam rejects the batch for one."""
    query = _orders_query()

    assert "INNER JOIN product_lines AS p" in query
    assert "r.product_id = p.product_id" in query
