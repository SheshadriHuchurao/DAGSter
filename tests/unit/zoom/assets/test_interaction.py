"""In this module are tests for the module `interaction`."""

from sharkninja.zoom.assets import interaction
from tests.unit.zoom.assets import _common as test_common


def test_interactions_csv() -> None:
    """Tests `interactions_csv`."""
    interactions_json = [
        {
            "start_time": "2024-12-03 22:40:32.00Z",
            "duration": 0,
            "queue_id": "UZZvhnztSv6lrUVDCAgBqg",
            "queue_name": "US_Robot_Voice",
            "engagement_id": "J5aRW1rTQeS_7L9O50XmWA",
            "direction": "inbound",
            "disposition": "05. Repeat Call - Not Resolved",
            "silence_event_count": 0,
            "crosstalk_event_count": 1,
            "hold_event_count": 1,
            "scorecard_name": None,
            "primary_language": "en",
            "screen_recording_status": "UNAVAILABLE",
            "interaction_info": {
                "from": "+16692520210",
                "to": "+12364352078",
                "interaction_id": "6oQvn0EqQ7i5R4IZl5cx8A",
                "consumer_name": "Jane Doe",
                "agent_name": "FE02-Carlos Amezquita",
                "channel_type": "AUDIO",
                "associated_ids": None,
            },
            "summary": {
                "evaluation_score": 0,
                "sentiment_score": 60.73,
                "engagement_score": 99.999429585,
            },
        }
    ]
    expected_decoded_csv_data = (
        "start_time,duration,queue_id,queue_name,interaction_id,agent_name,"
        "channel_type,associated_ids,engagement_id,direction,disposition,"
        "silence_event_count,crosstalk_event_count,hold_event_count,"
        "scorecard_name,evaluation_score,sentiment_score,engagement_score,"
        "primary_language,screen_recording_status\r\n2024-12-03 22:40:32.00Z,"
        "0,UZZvhnztSv6lrUVDCAgBqg,US_Robot_Voice,6oQvn0EqQ7i5R4IZl5cx8A,"
        "FE02-Carlos Amezquita,AUDIO,,J5aRW1rTQeS_7L9O50XmWA,inbound,"
        "05. Repeat Call - Not Resolved,0,1,1,,0,60.73,99.999429585,en,"
        "UNAVAILABLE\r\n"
    )
    test_common.test_csv_asset(
        interaction.interactions_csv,
        interactions_json,
        expected_decoded_csv_data,
    )
