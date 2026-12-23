"""In this module are tests for the module `engagement_event`."""

from typing import Any

from sharkninja.zoom.assets import engagement_event
from tests.unit.zoom.assets import _common


def test_voice_and_video_engagement_ids() -> None:
    """Tests the asset `voice_and_video_engagement_ids`."""
    engagement_reports_consolidated = [
        {
            "engagement_id": "eEP1ezDRRTiUw26tM9R29g",
            "channels": [{"channel": "voice"}],
        },
        {
            "engagement_id": "iLCcQhqmS3mX4RJw5ULygg",
            "channels": [{"channel": "voice"}, {"channel": "video"}],
        },
        {
            "engagement_id": "abcdefqmS3mX4RJw5ULygg",
            "channels": [{"channel": "voice"}, {"channel": "video"}],
        },
    ]
    ids = engagement_event.voice_and_video_engagement_ids(
        engagement_reports_consolidated
    )
    assert ids == [
        "eEP1ezDRRTiUw26tM9R29g",
        "iLCcQhqmS3mX4RJw5ULygg",
        "abcdefqmS3mX4RJw5ULygg",
    ]


def test_engagement_events_csv() -> None:
    """Tests the asset `engagement_events_csv`."""
    engagement_events_json: list[dict[str, Any]] = [
        {
            "engagement_id": "eEP1ezDRRTiUw26tM9R29g",
            "events": [
                {
                    "start_time": "2025-04-30T23:59:55Z",
                    "event_name": "Start",
                    "channel": "voice",
                    "channel_source": "",
                    "event_content": '{"flow_id":"tKqKoFlMTvaECIkITwNpUg",'
                    '"flow_name":"US_SN_Voice"}',
                }
            ],
        },
        {
            "engagement_id": "abcdefDRRTiUw26tM9R29g",
        },
    ]
    expected_decoded_output = (
        "engagement_id,events\r\neEP1ezDRRTiUw26tM9R29g,"
        "\"[{'start_time': '2025-04-30T23:59:55Z', 'event_name': "
        "'Start', 'channel': 'voice', 'channel_source': '', "
        '\'event_content\': \'{""flow_id"":""tKqKoFlMTvaECIkITwNpUg"",'
        '""flow_name"":""US_SN_Voice""}\'}]"\r\n'
    )
    _common.test_csv_asset(
        engagement_event.engagement_events_csv,
        engagement_events_json,
        expected_decoded_output,
    )
