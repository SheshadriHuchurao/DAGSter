"""Tests the vendor_email Snowflake client."""

from unittest import mock

import dagster
from sharkninja.vendor_email import _feeds, _snowflake
from tests.unit.vendor_email import _helpers


def test_the_stage_reads_the_clients_bucket_and_the_table_is_the_feeds() -> (
    None
):
    """A stage over the legacy bucket would COPY nothing and still pass."""
    feed = _helpers.feed()
    context = dagster.build_asset_context()
    context.log.metadata["job_name"] = "a_job"
    context.log.metadata["op_name"] = "an_op"
    connection = mock.Mock()
    connection.execute_stream.return_value = []
    client = _snowflake.Client(
        context.log, mock.Mock(), feed.data_set_def, connection
    )
    with mock.patch.object(_snowflake.catalog, "FEEDS", (feed,)):
        client.create_table_declare_schema()

    scripts = [
        call.args[0].read()
        for call in connection.execute_stream.call_args_list
    ]
    (stage,) = [script for script in scripts if "STAGE" in script]
    assert f"s3://{_snowflake.Client.bucket}/{feed.data_set_def.path}" in stage
    connection.execute_string.assert_called_once_with(
        _feeds.create_table_sql(feed)
    )
    assert "ALTER TABLE" in scripts[-1]
