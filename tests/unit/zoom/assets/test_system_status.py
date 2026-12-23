"""In this module are tests for the module `system_status`."""

from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import system_status
from tests.unit.zoom.assets import _common as test_common


def test_system_statuses_csv() -> None:
    """Tests the asset `system_statuses_csv`."""
    system_statuses_json = [
        {
            "status_id": "1",
            "status_name": "Ready",
            "status_type": "default",
            "status_category": "agent_status",
            "enable": True,
            "status_assigned_queues": [],
        },
        {
            "status_id": "2",
            "status_name": "Lunch",
            "status_type": "custom",
            "status_category": "queue_opt_out_and_not_ready_status",
            "enable": False,
            "status_assigned_queues": [
                {"id": "123", "value": "customer queue"}
            ],
        },
    ]
    expected_decoded_csv_data = (
        "status_id,status_name,status_type,status_category,enable,"
        "status_assigned_queues\r\n"
        "1,Ready,default,agent_status,True,[]\r\n"
        "2,Lunch,custom,queue_opt_out_and_not_ready_status,False,"
        '"[{""id"": ""123"", ""value"": ""customer queue""}]"\r\n'
    )
    test_common.test_csv_asset(
        system_status.system_statuses_csv,
        system_statuses_json,
        expected_decoded_csv_data,
    )


def test_system_statuses_s3() -> None:
    """Tests the asset `system_statuses_s3`."""
    test_common.test_s3_asset(
        system_status.system_statuses_s3, "/zoom/system-statuses.csv.gz"
    )


def test_system_statuses_table() -> None:
    """Tests the asset `system_statuses_table`."""
    test_common.test_table_asset(
        system_status.system_statuses_table, "system_statuses"
    )


def test_system_statuses_json() -> None:
    """Tests the asset `system_statuses_json`."""
    repeated = {"status_id": "4KaOt8KrSySEgxnNPd35SQ"}
    test_common.test_json_asset(
        system_status.system_statuses_json,
        # The same record on both sides of a page boundary.
        [repeated, repeated],
        _zoom_api.ResultSetRequest(
            endpoint="/contact_center/system_statuses",
            array_key="statuses",
            page_size=_constants.MaxPageSize.MEDIUM,
        ),
        expected_records=[repeated],
    )


def test_system_statuses_json_rejects_an_empty_result_set() -> None:
    """Tests that an empty result set raises."""
    test_common.test_json_asset_rejects_an_empty_result_set(
        system_status.system_statuses_json
    )
