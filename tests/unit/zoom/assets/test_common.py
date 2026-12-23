"""In this module are tests for the module `_common`."""

import collections
import datetime
import gzip
import io
import string
from typing import cast
from unittest import mock

import pytest

import dagster
from sharkninja.common import division, partition_utils
from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_pipe() -> None:
    """Tests that `pipe` orchestrates API fetch, S3 upload, and Snowflake merge."""
    context = dagster.build_asset_context(partition_key="2025-03-01")
    request = _common.PipeRequest(
        context=context,
        zoom_resource=mock.sentinel.zoom_resource,
        s3_resource=mock.sentinel.s3_resource,
        snowflake=mock.sentinel.snowflake_resource,
        endpoint="/endpoint",
        array_key="items",
        time_parameter_prefix=_common.END_TIME,
        data_set_name="recordings",
        attribute_names=collections.OrderedDict([("recording_id", None)]),
    )

    serial_client = mock.Mock()
    serial_client.get_result_set.return_value = [{"recording_id": "r1"}]
    converter = mock.Mock()
    converter.convert.return_value = io.BytesIO(b"csv-bytes")

    with (
        mock.patch.object(
            _zoom_api, "SerialClient", return_value=serial_client
        ) as serial_client_cls,
        mock.patch.object(
            _common, "CSVConverter", return_value=converter
        ) as converter_cls,
        mock.patch.object(_common, "define_data_set") as define_data_set,
        mock.patch(
            "sharkninja.zoom.assets._common.partition_utils.upload_to_s3"
        ) as upload_to_s3,
        mock.patch.object(_common, "merge") as merge,
    ):
        _common.pipe(request)

    serial_client_cls.assert_called_once_with(mock.sentinel.zoom_resource)
    serial_client.get_result_set.assert_called_once_with(
        _zoom_api.ResultSetRequest(
            endpoint="/endpoint",
            array_key="items",
            time_range=_zoom_api.TimeRange.for_day("2025-03-01"),
            time_parameter_prefix=_common.END_TIME,
        )
    )
    converter_cls.assert_called_once_with(request.attribute_names)
    converter.convert.assert_called_once_with([{"recording_id": "r1"}])
    define_data_set.assert_called_once_with("recordings")
    upload_to_s3.assert_called_once_with(
        "2025-03-01",
        mock.sentinel.s3_resource,
        define_data_set.return_value,
        converter.convert.return_value,
    )
    merge.assert_called_once_with(
        context,
        mock.sentinel.s3_resource,
        mock.sentinel.snowflake_resource,
        define_data_set.return_value,
    )


def test_pipe_start_end_equal() -> None:
    """Tests that `pipe` uses a zero-width time range when `start_end_equal`."""
    context = dagster.build_asset_context(partition_key="2025-03-01")
    request = _common.PipeRequest(
        context=context,
        zoom_resource=mock.sentinel.zoom_resource,
        s3_resource=mock.sentinel.s3_resource,
        snowflake=mock.sentinel.snowflake_resource,
        endpoint="/endpoint",
        array_key="items",
        time_parameter_prefix=_common.END_TIME,
        data_set_name="recordings",
        attribute_names=collections.OrderedDict([("recording_id", None)]),
        start_end_equal=True,
    )

    serial_client = mock.Mock()
    serial_client.get_result_set.return_value = [{"recording_id": "r1"}]
    converter = mock.Mock()
    converter.convert.return_value = io.BytesIO(b"csv-bytes")

    with (
        mock.patch.object(
            _zoom_api, "SerialClient", return_value=serial_client
        ),
        mock.patch.object(_common, "CSVConverter", return_value=converter),
        mock.patch.object(_common, "define_data_set"),
        mock.patch(
            "sharkninja.zoom.assets._common.partition_utils.upload_to_s3"
        ),
        mock.patch.object(_common, "merge"),
    ):
        _common.pipe(request)

    expected_start = datetime.datetime(
        2025, 3, 1, tzinfo=datetime.timezone.utc
    )
    serial_client.get_result_set.assert_called_once_with(
        _zoom_api.ResultSetRequest(
            endpoint="/endpoint",
            array_key="items",
            time_range=_zoom_api.TimeRange(expected_start, expected_start),
            time_parameter_prefix=_common.END_TIME,
        )
    )


def test_pipe_deduplicates() -> None:
    """Tests that `pipe` deduplicates records."""
    context = dagster.build_asset_context(partition_key="2026-03-05")
    request = _common.PipeRequest(
        context=context,
        zoom_resource=mock.sentinel.zoom_resource,
        s3_resource=mock.sentinel.s3_resource,
        snowflake=mock.sentinel.snowflake_resource,
        endpoint="/endpoint",
        array_key="items",
        data_set_name="recordings",
        attribute_names=collections.OrderedDict([("recording_id", None)]),
        primary_key=("recording_id",),
    )

    duplicate_records = [
        {"recording_id": "r1"},
        {"recording_id": "r2"},
        {"recording_id": "r1"},
    ]
    serial_client = mock.Mock()
    serial_client.get_result_set.return_value = duplicate_records
    converter = mock.Mock()
    converter.convert.return_value = io.BytesIO(b"csv-bytes")

    with (
        mock.patch.object(
            _zoom_api, "SerialClient", return_value=serial_client
        ),
        mock.patch.object(_common, "CSVConverter", return_value=converter),
        mock.patch.object(_common, "define_data_set"),
        mock.patch(
            "sharkninja.zoom.assets._common.partition_utils.upload_to_s3"
        ),
        mock.patch.object(_common, "merge"),
    ):
        _common.pipe(request)

    converter.convert.assert_called_once_with(
        [{"recording_id": "r1"}, {"recording_id": "r2"}]
    )


def test_pipe_filters_missing_primary_key() -> None:
    """Tests that `pipe` filters out records missing a primary key."""
    context = dagster.build_asset_context(partition_key="2026-03-05")
    request = _common.PipeRequest(
        context=context,
        zoom_resource=mock.sentinel.zoom_resource,
        s3_resource=mock.sentinel.s3_resource,
        snowflake=mock.sentinel.snowflake_resource,
        endpoint="/endpoint",
        array_key="items",
        data_set_name="recordings",
        attribute_names=collections.OrderedDict([("recording_id", None)]),
        primary_key=("recording_id",),
    )

    records = [
        {"recording_id": "r1"},
        {"other_id": "r2"},
        {"recording_id": "r3"},
    ]
    serial_client = mock.Mock()
    serial_client.get_result_set.return_value = records
    converter = mock.Mock()
    converter.convert.return_value = io.BytesIO(b"csv-bytes")

    with (
        mock.patch.object(
            _zoom_api, "SerialClient", return_value=serial_client
        ),
        mock.patch.object(_common, "CSVConverter", return_value=converter),
        mock.patch.object(_common, "define_data_set"),
        mock.patch(
            "sharkninja.zoom.assets._common.partition_utils.upload_to_s3"
        ),
        mock.patch.object(_common, "merge"),
    ):
        _common.pipe(request)

    converter.convert.assert_called_once_with(
        [{"recording_id": "r1"}, {"recording_id": "r3"}]
    )


def test_build_partition_def_daily() -> None:
    """Tests the function `build_partition_def` with a daily partition key."""
    domain_name = division.DomainName("rome")
    a_data_set_def = division.PartitionedDataSetDef(domain_name, "territories")
    context = dagster.build_asset_context(partition_key="2024-09-05")
    partition_def = partition_utils.build_partition_def(
        a_data_set_def, context.partition_key
    )
    assert partition_def.data_set_def == a_data_set_def
    assert str(partition_def.path).endswith(
        "rome/territories/2024/09/05.csv.gz"
    )


def test_convert_page_to_csv() -> None:
    """Tests `convert_page_to_csv`."""
    context = dagster.build_asset_context()
    page = [
        {
            _constants.USER_ID: "u1",
            _constants.PAGE_SIZE: 2,
            _constants.TOTAL_RECORDS: 2,
            "queues": [{"queue_id": "q1"}, {"queue_id": "q2"}],
        },
        {
            "code": 3001,
            "message": "User does not exist: u2",
        },
    ]
    included_fields = ("queue_id", _constants.USER_ID)
    io_object = _common.convert_page_to_csv(
        context.log, page, "queues", included_fields
    )
    decoded = gzip.decompress(io_object.getvalue()).decode()
    expected = "queue_id,user_id\r\nq1,u1\r\nq2,u1\r\n"
    assert decoded == expected


def test_convert_page_to_csv_warns_when_pagination_is_required(
    capsys: pytest.CaptureFixture,
) -> None:
    """Tests the warning for a page with more records than its page size."""
    context = dagster.build_asset_context()
    page = [
        {
            _constants.USER_ID: "u1",
            _constants.PAGE_SIZE: 2,
            _constants.TOTAL_RECORDS: 3,
            "queues": [{"queue_id": "q1"}, {"queue_id": "q2"}],
        }
    ]

    io_object = _common.convert_page_to_csv(
        context.log, page, "queues", ("queue_id", _constants.USER_ID)
    )

    captured = capsys.readouterr()
    assert (
        "Pagination required for user_id=u1: total_records=3, page_size=2"
        in captured.err
    )
    assert gzip.decompress(io_object.getvalue()).decode() == (
        "queue_id,user_id\r\nq1,u1\r\nq2,u1\r\n"
    )


def test_get_user_details() -> None:
    """Tests `get_user_details`."""
    zoom_resource = cast(_zoom_api.Resource, object())
    user_ids = ["1", "2"]
    expected = [{"id": "1"}]
    mock_client = mock.Mock()
    mock_client.get_specific_entity_info.return_value = expected
    with mock.patch(
        "sharkninja.zoom.assets._common._zoom_api.ParallelClient",
        return_value=mock_client,
    ) as mock_parallel:
        result = _common.get_user_details(zoom_resource, user_ids, "skills")
    assert result == expected
    mock_parallel.assert_called_once()
    args, _ = mock_parallel.call_args
    assert args[0] is zoom_resource
    assert isinstance(args[1], string.Template)
    assert args[1].template == "/contact_center/users/${identifier}/skills"
    assert args[2] == _constants.USER_ID
    assert args[3] == _constants.RateLimit.MEDIUM
    mock_client.get_specific_entity_info.assert_called_once_with(user_ids)


_PARENT_ATTRIBUTE_NAMES = collections.OrderedDict(
    [("user_id", None), ("channel_settings", ["voice", "video"])]
)


def test_csv_converter_rejects_an_absent_parent_attribute() -> None:
    """Tests `CSVConverter` when a parent attribute is absent.

    Emptying the children would publish a row of nulls behind a green
    run, with the last good CSV already overwritten in S3, so an
    attribute Zoom does not return raises instead.
    """
    converter = _common.CSVConverter(_PARENT_ATTRIBUTE_NAMES)
    with pytest.raises(KeyError, match='"channel_settings" is absent'):
        converter.extract_attribute_values({"user_id": "u1"})


def test_csv_converter_rejects_a_non_object_parent_attribute() -> None:
    """Tests `CSVConverter` when a parent attribute is not an object.

    Emptying the children would publish null columns behind a green run,
    so a response that no longer matches the configured shape raises.
    """
    converter = _common.CSVConverter(_PARENT_ATTRIBUTE_NAMES)
    with pytest.raises(TypeError, match='"channel_settings" is a list'):
        converter.extract_attribute_values(
            {"user_id": "u1", "channel_settings": [{"voice": True}]}
        )
