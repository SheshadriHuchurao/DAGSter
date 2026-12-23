"""In this module are tests for the module `recording`."""

from unittest import mock

import dagster
from sharkninja.zoom.assets import recording
from tests.unit import _utils
from tests.unit.zoom.assets import _common as test_common


def test_recordings_csv() -> None:
    """Tests the asset `recordings_csv`."""
    recordings_json = [
        {
            "recording_id": "2jvWTz_zRuy-qSH1_fLVrQ",
            "engagement_id": "-1MgFq2gSMqSSavQJH2BRQ",
            "queue_id": "ZWQ0ACE91C195FB62CFF8F3F6030A754C8A",
            "cc_queue_id": "-3J9sAtJTs63zoxcpLEJoA",
            "queue_name": "FR_Main_Voice",
            "recording_duration": 805,
            "recording_start_time": "2024-08-07T07:27:34Z",
            "recording_end_time": "2024-08-07T07:41:00Z",
            "user_id": "5GSZrMAJSmaE8nFJInRh6Q",
            "display_name": "AS01-Andrei Stefan Magdas",
            "user_email": "andrei.magdas@sharkninja.ascensos.net",
            "recording_type": "automatic",
            "channel_type": "voice",
            "channel": "voice",
            "direction": "inbound",
            "download_url": "https://www.zoom.us/v2/contact_center/recording"
            "/download/2jvWTz_zRuy-qSH1_fLVrQ?type=voice",
            "transcript_url": "https://www.zoom.us/v2/contact_center/recording"
            "/transcripts/download/2jvWTz_zRuy-qSH1_fLVrQ?type=voice",
            "playback_url": "https://www.zoom.us/v2/contact_center/recording"
            "/playback/2jvWTz_zRuy-qSH1_fLVrQ?type=voice",
            "owner_id": "ZWQ0ACE91C195FB62CFF8F3F6030A754C8A",
            "owner_name": "FR_Main_Voice",
            "owner_type": "queue",
            "flow_id": "EFSh4IJ7R1qBE7SDbyouoQ",
            "flow_name": "FR_Voice",
            "consumer_number": "+00000000000",
            "consumers": [{"consumer_number": "+00000000000"}],
        }
    ]
    expected_decoded_csv_data = (
        "recording_id,cc_queue_id,queue_name,recording_duration,download_url,"
        "transcript_url,playback_url,recording_start_time,recording_end_time,"
        "user_id,display_name,user_email,recording_type,channel,direction,"
        "owner_id,owner_name,owner_type,engagement_id,flow_name,flow_id\r\n"
        "2jvWTz_zRuy-qSH1_fLVrQ,-3J9sAtJTs63zoxcpLEJoA,FR_Main_Voice,805,"
        "https://www.zoom.us/v2/contact_center/recording/download/"
        "2jvWTz_zRuy-qSH1_fLVrQ?type=voice,"
        "https://www.zoom.us/v2/contact_center/recording/transcripts/"
        "download/2jvWTz_zRuy-qSH1_fLVrQ?type=voice,"
        "https://www.zoom.us/v2/contact_center/recording/playback/"
        "2jvWTz_zRuy-qSH1_fLVrQ?type=voice,"
        "2024-08-07T07:27:34Z,2024-08-07T07:41:00Z,5GSZrMAJSmaE8nFJInRh6Q,"
        "AS01-Andrei Stefan Magdas,andrei.magdas@sharkninja.ascensos.net,"
        "automatic,voice,inbound,ZWQ0ACE91C195FB62CFF8F3F6030A754C8A,"
        "FR_Main_Voice,queue,-1MgFq2gSMqSSavQJH2BRQ,FR_Voice,"
        "EFSh4IJ7R1qBE7SDbyouoQ\r\n"
    )
    test_common.test_csv_asset(
        recording.recordings_csv, recordings_json, expected_decoded_csv_data
    )


def test_recordings_duplicates_removed() -> None:
    """Tests the asset `recordings_duplicates_removed`."""
    context = dagster.build_asset_context(partition_key="2025-02-06")
    s3_resource = mock.MagicMock()
    snowflake_resource = mock.MagicMock()
    recording.recordings_duplicates_removed(
        context, s3_resource, snowflake_resource
    )
    extractor = _utils.SQLStatementExtractor.from_mock_db_resource(
        snowflake_resource
    )
    statement = extractor.get(0)
    assert statement.startswith("USE SCHEMA zoom;")
    assert "TO_DATE('2025-02-06')" in statement
    assert "DELETE" in statement
