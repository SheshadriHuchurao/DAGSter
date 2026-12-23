"""In this module are tests for the module `engagement_report`."""

from typing import Any, Final, cast
from unittest import mock

import pytest

import dagster
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common, engagement_report
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


_CHANNEL_COUNT: Final = len(engagement_report._CHANNELS)


def test_engagement_reports_json() -> None:
    """Tests `engagement_reports_json`."""
    resource = mock.Mock()
    date = "2024-07-07"
    context = dagster.build_asset_context(partition_key=date)
    mock_reports = [
        {_common.ENGAGEMENT_ID: 2},
    ]
    with mock.patch("sharkninja.zoom._zoom_api.SerialClient") as client:
        client.return_value.get_result_set.return_value = mock_reports
        reports = engagement_report.engagement_reports_json(context, resource)
    assert reports == mock_reports * _CHANNEL_COUNT
    assert client.return_value.get_result_set.call_count == _CHANNEL_COUNT
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/analytics/historical/details/metrics",
        array_key="details",
        time_range=_zoom_api.TimeRange.for_day(date),
        additional_query_arguments={_common.CHANNEL: "email"},
    )
    client.return_value.get_result_set.assert_called_with(request)


def test_engagement_reports_consolidated() -> None:
    """Tests `engagement_reports_consolidated`."""
    context = dagster.build_asset_context()
    engagement_reports_json = [
        {_common.ENGAGEMENT_ID: "the first", "foo": 2, "shared": 4},
        {_common.ENGAGEMENT_ID: "the first", "bar": 3, "shared": 4},
        {_common.ENGAGEMENT_ID: "the second"},
    ]
    consolidated = engagement_report.engagement_reports_consolidated(
        context, engagement_reports_json
    )
    assert consolidated == [
        {
            _common.ENGAGEMENT_ID: "the first",
            "foo": 2,
            "bar": 3,
            "shared": 4,
        },
        {_common.ENGAGEMENT_ID: "the second"},
    ]


def test_engagement_reports_consolidated_same_key_diff_val() -> None:
    """Tests `engagement_reports_consolidated` when values are different
    for the same key, same engagement id."""
    context = dagster.build_asset_context()
    engagement_reports_json = [
        {_common.ENGAGEMENT_ID: "the first", "foo": 1, "shared": 4},
        {_common.ENGAGEMENT_ID: "the first", "foo": 2, "shared": 4},
        {_common.ENGAGEMENT_ID: "the second"},
    ]

    with pytest.raises(
        AssertionError,
        match="Mismatch for engagement the first, key 'foo': 1 != 2",
    ):
        engagement_report.engagement_reports_consolidated(
            context, engagement_reports_json
        )


def test_engagement_reports_consolidated_index_mapping() -> None:
    """Tests that indexed_engagement_ids correctly uses len(consolidated)."""
    context = dagster.build_asset_context()
    engagement_reports_json = [
        {
            _common.ENGAGEMENT_ID: "first",
            "channel": "voice",
            "duration": 100,
        },  # idx=0, will be at consolidated[0]
        {
            _common.ENGAGEMENT_ID: "second",
            "channel": "messaging",
            "duration": 200,
        },  # idx=1, will be at consolidated[1]
        {
            _common.ENGAGEMENT_ID: "first",
            "channel": "voice",
            "duration": 100,
        },  # idx=2, duplicate - should merge into consolidated[0]
        {
            _common.ENGAGEMENT_ID: "third",
            "channel": "voice",
            "duration": 300,
        },  # idx=3, will be at consolidated[2]
    ]

    consolidated = cast(
        list[dict[str, Any]],
        engagement_report.engagement_reports_consolidated(
            context, engagement_reports_json
        ),
    )

    assert len(consolidated) == 3

    first_engagement = consolidated[0]
    assert first_engagement[_common.ENGAGEMENT_ID] == "first"
    assert first_engagement["duration"] == 100

    assert consolidated[1][_common.ENGAGEMENT_ID] == "second"
    assert consolidated[2][_common.ENGAGEMENT_ID] == "third"


def test_engagement_reports_csv() -> None:
    """Tests `engagement_reports_csv`."""
    engagement_reports_json = [
        {
            "direction": "inbound",
            "queues": [
                {
                    "queue_id": "none",
                    "cc_queue_id": "no_queue_id",
                    "queue_name": "No Queue Used",
                }
            ],
            "flows": [
                {
                    "flow_id": "1",
                    "flow_name": "DE_Voice",
                    "flow_version": "27",
                }
            ],
            "engagement_id": "UhGQEo16QkuYEHeIdvyoKg",
            "channels": [{"channel": "voice"}],
            "consumer_number": "+000000000000",
            "start_time": "2024-08-07T23:25:50Z",
            "results": "contained",
            "total_duration": 16,
            "ivr_duration": 16,
            "waiting_duration": 0,
            "talking_duration": 0,
            "hold_duration": 0,
            "wrap_up_duration": 0,
            "total_flow_duration": 0,
            "queue_wait_type": "live_waiting",
            "last_widget_name": "phone_send_media Out Of Hours Message",
            "dialed_numbers": ["+00000000000"],
            "ring_duration": 0,
        }
    ]
    expected_decoded_csv_data = (
        "engagement_id,channels,direction,consumer_id,"
        "start_time,results,total_duration,ivr_duration,"
        "waiting_duration,talking_duration,hold_duration,wrap_up_duration,"
        "disposition_id,disposition_name,flows,queues,agents,"
        "total_flow_duration,queue_wait_type,last_widget_name,"
        "agent_first_message_speed,dialed_numbers,callback_waiting_duration,"
        "callback_pending_duration,handling_duration,ring_duration,"
        "required_skills,optional_skills,agent_skills\r\n"
        "UhGQEo16QkuYEHeIdvyoKg,[{'channel': 'voice'}],inbound,"
        ",2024-08-07T23:25:50Z,contained,16,16,0,0,0,0,,,"
        "\"[{'flow_id': '1', 'flow_name': 'DE_Voice',"
        " 'flow_version': '27'}]\","
        "\"[{'queue_id': 'none', 'cc_queue_id': 'no_queue_id', "
        "'queue_name': 'No Queue Used'}]\",,0,live_waiting,"
        "phone_send_media Out Of Hours Message,,['+00000000000'],,,,0,,,\r\n"
    )
    test_common.test_csv_asset(
        engagement_report.engagement_reports_csv,
        engagement_reports_json,
        expected_decoded_csv_data,
    )
