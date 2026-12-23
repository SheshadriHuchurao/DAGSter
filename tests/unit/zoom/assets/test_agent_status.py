"""In this module are tests for the module `agent_status`."""

from sharkninja.zoom.assets import agent_status
from tests.unit.zoom.assets import _common as test_common


def test_agent_statuses_csv() -> None:
    """Tests `agent_statuses_csv`."""
    agent_statuses_json = [
        {
            "user_id": "jhhBoZUeTqGa4YZhdDioPA",
            "display_name": "FE02-Ana Trivino",
            "status_id": "2",
            "status_name": "Not Ready",
            "sub_status_id": "fqhX7l1_QD61n74Uo73Rtg",
            "sub_status_name": "03-Extnd Wrap",
            "start_time": "2024-08-07T23:50:25Z",
            "end_time": "2024-08-08T00:00:10Z",
            "duration": 585,
            "occupied_engagements": "redundant info",
        }
    ]
    expected_decoded_csv_data = (
        "user_id,display_name,status_id,occupied_queue_id,"
        "occupied_queue_name,occupied_engagement_id,status_name,"
        "sub_status_id,sub_status_name,start_time,end_time,"
        "duration\r\njhhBoZUeTqGa4YZhdDioPA,FE02-Ana Trivino,2,,,,"
        "Not Ready,fqhX7l1_QD61n74Uo73Rtg,03-Extnd Wrap,"
        "2024-08-07T23:50:25Z,2024-08-08T00:00:10Z,585\r\n"
    )
    test_common.test_csv_asset(
        agent_status.agent_statuses_csv,
        agent_statuses_json,
        expected_decoded_csv_data,
    )
