"""In this module are tests for the module `queue`."""

from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import queue
from tests.unit.zoom.assets import _common as test_common


def test_queues_csv() -> None:
    """Tests the asset `queues_csv`."""
    queues_json = [
        {
            "queue_id": "ZWQF031B9B07D4ADF199E9B3BADB45103AC",
            "cc_queue_id": "xqJE_cgERLyAJHYYL5LLeg",
            "queue_name": "FR_Espresso_TS",
            "agents_count": 47,
            "supervisors_count": 132,
            "channel_types": ["work_item"],
            "channel": "work_item",
            "modified_by": "IGTRVt3gQ2i-WjoUIjeZxw",
            "last_modified_time": "2026-07-13T14:06:03Z",
        },
        # `modified_by` is absent from a small number of queues.
        {
            "queue_id": "ZWQDB78A4DE405083A2E73599D0DF434FB9",
            "cc_queue_id": "tNILcwW9T1CU1pw7waF9VA",
            "queue_name": "NLEN_Main_Voice",
            "agents_count": 0,
            "supervisors_count": 0,
            "channel_types": ["voice"],
            "channel": "voice",
            "last_modified_time": "2026-07-17T06:54:31Z",
        },
    ]
    expected_decoded_csv_data = (
        "queue_id,cc_queue_id,queue_name,agents_count,supervisors_count,"
        "channel_types,channel,modified_by,last_modified_time\r\n"
        "ZWQF031B9B07D4ADF199E9B3BADB45103AC,xqJE_cgERLyAJHYYL5LLeg,"
        'FR_Espresso_TS,47,132,"[""work_item""]",work_item,'
        "IGTRVt3gQ2i-WjoUIjeZxw,2026-07-13T14:06:03Z\r\n"
        "ZWQDB78A4DE405083A2E73599D0DF434FB9,tNILcwW9T1CU1pw7waF9VA,"
        'NLEN_Main_Voice,0,0,"[""voice""]",voice,,2026-07-17T06:54:31Z\r\n'
    )
    test_common.test_csv_asset(
        queue.queues_csv, queues_json, expected_decoded_csv_data
    )


def test_queues_s3() -> None:
    """Tests the asset `queues_s3`."""
    test_common.test_s3_asset(queue.queues_s3, "/zoom/queues.csv.gz")


def test_queues_table() -> None:
    """Tests the asset `queues_table`."""
    test_common.test_table_asset(queue.queues_table, "queues")


def test_queues_json() -> None:
    """Tests the asset `queues_json`."""
    repeated = {"cc_queue_id": "xqJE_cgERLyAJHYYL5LLeg"}
    test_common.test_json_asset(
        queue.queues_json,
        # The same record on both sides of a page boundary.
        [repeated, repeated],
        _zoom_api.ResultSetRequest(
            endpoint="/contact_center/queues",
            array_key="queues",
            page_size=_constants.MaxPageSize.MEDIUM,
        ),
        expected_records=[repeated],
    )


def test_queues_json_rejects_an_empty_result_set() -> None:
    """Tests that an empty result set raises."""
    test_common.test_json_asset_rejects_an_empty_result_set(queue.queues_json)
