"""In this module are tests for the module `assets.vendor_performance`."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import datetime
import gzip
import pathlib
from typing import Any
from unittest import mock

import pytest

import dagster
from sharkninja.common import constants, division
from sharkninja.meli_vendor_performance import _constants
from sharkninja.meli_vendor_performance.assets import vendor_performance
from tests.unit import conftest
from tests.unit.meli_vendor_performance import _report

_PARTITION_KEY = "2026-11-23"
_WEEK_START = datetime.date.fromisoformat(_PARTITION_KEY)


def test_weekly_partitions_start_on_monday() -> None:
    """Tests that every partition key is a Monday."""
    keys = vendor_performance.WEEKLY_PARTITIONS_DEF.get_partition_keys(
        current_time=datetime.datetime(2026, 12, 8, tzinfo=datetime.UTC)
    )
    assert keys[0] == _constants.PARTITION_START_DATE
    assert keys[-1] == "2026-11-30"
    for key in keys:
        assert datetime.date.fromisoformat(key).weekday() == 0


def test_s3_asset_uploads_one_file_for_each_data_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests that the fetch asset writes three files, one for each table."""
    monkeypatch.setenv(_constants.CLIENT_ID_ENV_VAR, "an-id")
    monkeypatch.setenv(_constants.CLIENT_SECRET_ENV_VAR, "a-secret")
    fetch = mock.Mock(return_value=_report.make_report(_WEEK_START))
    monkeypatch.setattr(vendor_performance._api, "fetch_weekly_report", fetch)
    uploads: list[tuple[division.PartitionDef, bytes]] = []
    buckets: list[str] = []

    def fake_upload(
        _s3: Any,
        file_def: division.PartitionDef,
        stream: Any,
        bucket: str,
    ) -> None:
        buckets.append(bucket)
        uploads.append((file_def, gzip.decompress(stream.getvalue())))

    monkeypatch.setattr(vendor_performance.utils, "upload_to_s3", fake_upload)
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)

    vendor_performance.meli_vendor_performance_s3(context, mock.Mock())

    fetch.assert_called_once()
    args = fetch.call_args.args
    assert args[0] == "an-id"
    assert args[1] == "a-secret"
    assert args[2] == _WEEK_START
    assert len(uploads) == 3
    assert buckets == [constants.NEW_AWS_BUCKET] * 3
    by_data_set = {
        str(file_def.data_set_def.data_set_name): (file_def, content)
        for file_def, content in uploads
    }
    assert set(by_data_set) == {
        _constants.PERIODS,
        _constants.SUMMARY_METRICS,
        _constants.PRODUCTS,
    }
    file_def, content = by_data_set[_constants.PRODUCTS]
    assert str(file_def.path).endswith(
        "meli-vendor-performance/products/2026/11/23.csv.gz"
    )
    lines = content.decode().splitlines()
    assert lines[0].startswith("site_id,vendor_id,week_start,")
    assert len(lines) == 1 + 2


def test_s3_asset_requires_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests that a missing credential is an error before any request."""
    monkeypatch.delenv(_constants.CLIENT_ID_ENV_VAR, raising=False)
    monkeypatch.delenv(_constants.CLIENT_SECRET_ENV_VAR, raising=False)
    fetch = mock.Mock()
    monkeypatch.setattr(vendor_performance._api, "fetch_weekly_report", fetch)
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    with pytest.raises(ValueError, match=_constants.CLIENT_ID_ENV_VAR):
        vendor_performance.meli_vendor_performance_s3(context, mock.Mock())
    fetch.assert_not_called()


@pytest.mark.parametrize(
    "asset_fn,data_set_name",
    [
        (vendor_performance.meli_periods_table, _constants.PERIODS),
        (
            vendor_performance.meli_summary_metrics_table,
            _constants.SUMMARY_METRICS,
        ),
        (vendor_performance.meli_products_table, _constants.PRODUCTS),
    ],
)
def test_table_assets_merge_the_partition(
    monkeypatch: pytest.MonkeyPatch,
    asset_fn: Any,
    data_set_name: str,
) -> None:
    """Tests that each table asset merges its own data set and week."""
    client_class = mock.MagicMock()
    monkeypatch.setattr(vendor_performance, "_Client", client_class)
    resource, connection, _ = conftest.build_mock_snowflake_resource()
    s3_resource = mock.Mock()
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    client_class.return_value.merge_partitions_into_table.return_value = [
        (3, 2)
    ]

    asset_fn(context, s3_resource, resource)

    construct_args = client_class.call_args.args
    assert construct_args[1] is s3_resource
    assert str(construct_args[2].data_set_name) == data_set_name
    assert construct_args[3] is connection
    client = client_class.return_value
    client.create_table_declare_schema.assert_called_once_with()
    (partition_defs,) = client.merge_partitions_into_table.call_args.args
    assert [d.date for d in partition_defs] == [_WEEK_START]
    series = client.merge_partitions_into_table.call_args.kwargs[
        "batch_series_name"
    ]
    assert series.startswith(_WEEK_START.strftime("%Y%m%d_"))
    assert series == vendor_performance._batch_series(
        _WEEK_START, context.run_id
    )
    client.execute_domain_script.assert_called_once_with(
        "drop_batch_table",
        {"batch_table_name": f"{data_set_name}_{series}_batch"},
    )


def test_table_asset_saves_the_table_and_the_row_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests that the asset saves the table and the counts of the merge."""
    client_class = mock.MagicMock()
    monkeypatch.setattr(vendor_performance, "_Client", client_class)
    client_class.return_value.merge_partitions_into_table.return_value = [
        (3, 2)
    ]
    resource, connection, _ = conftest.build_mock_snowflake_resource()
    connection.database = "A_DATABASE"
    connection.schema = "MELI_VENDOR_PERFORMANCE"
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)

    vendor_performance.meli_products_table(context, mock.Mock(), resource)

    assert context.get_output_metadata("result") == {
        "table": "A_DATABASE.MELI_VENDOR_PERFORMANCE.products",
        "rows_merged": 5,
        "rows_inserted": 3,
        "rows_updated": 2,
    }


def test_log_merge_logs_the_table_and_the_row_counts() -> None:
    """Tests that the log line names the table and the three row counts."""
    context = mock.Mock()

    vendor_performance._log_merge(context, "DB.SCHEMA.products", [(3, 2)])

    context.log.info.assert_called_once_with(
        "Merged %d rows into %s: %d inserted, %d updated",
        5,
        "DB.SCHEMA.products",
        3,
        2,
    )


def test_table_asset_drops_the_batch_table_after_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests that a failed merge still drops the batch table of the week."""
    client_class = mock.MagicMock()
    monkeypatch.setattr(vendor_performance, "_Client", client_class)
    client = client_class.return_value
    client.merge_partitions_into_table.side_effect = RuntimeError("merge")
    resource, _, _ = conftest.build_mock_snowflake_resource()
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)

    with pytest.raises(RuntimeError, match="merge"):
        vendor_performance.meli_products_table(context, mock.Mock(), resource)

    client.execute_domain_script.assert_called_once()


def test_batch_series_differs_for_each_run_and_is_a_safe_name() -> None:
    """Tests that two runs of one week get two names, with safe characters."""
    first = vendor_performance._batch_series(
        _WEEK_START, "A1B2-c3d4-e5f6-9999"
    )
    second = vendor_performance._batch_series(_WEEK_START, "ffff-0000-1111")
    assert first != second
    assert first == "20261123_a1b2c3d4e5f6"
    assert (
        vendor_performance._batch_series(_WEEK_START, "") == "20261123_local"
    )


def test_read_env_var_rejects_an_empty_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests that an empty variable is an error."""
    monkeypatch.setenv("A_TEST_VARIABLE", "")
    with pytest.raises(ValueError, match="A_TEST_VARIABLE"):
        vendor_performance._read_env_var("A_TEST_VARIABLE")


def test_client_creates_the_stage_over_the_data_team_bucket() -> None:
    """Tests that the stage is over the bucket of the data team."""
    s3_resource = mock.Mock()
    client = vendor_performance._Client(
        mock.Mock(),
        s3_resource,
        vendor_performance._DATA_SET_DEFS[_constants.PRODUCTS],
        mock.Mock(),
    )
    with mock.patch.object(client, "create_stage_from_resource") as create:
        client.create_stage(s3_resource, pathlib.Path("a/b"), "a_stage")
    create.assert_called_once_with(
        s3_resource, constants.NEW_AWS_BUCKET, "a/b", "a_stage"
    )
