"""In this module are tests for the module `flow`."""

from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import flow
from tests.unit.zoom.assets import _common as test_common


def test_flows_csv() -> None:
    """Tests the asset `flows_csv`."""
    flows_json = [
        {
            "flow_id": "C_48bKGdQwC1FfSZPwdETg",
            "flow_name": "UK_SN_Voice",
            "flow_description": "",
            "channel": "voice",
            "status": "published",
            "modified_by": "z1XOnbanTRCUWuf5duKUcQ",
            "last_modified_time": "2026-07-17T06:54:31Z",
            "entry_points": [{"entry_number": "+17812176128"}],
            "flow_versions": [
                {
                    "flow_version_id": "EWg5URJZRXKwfbLJpeJWyA",
                    "flow_version_description": "Version 1",
                    "flow_version_status": "published",
                    "flow_version": 1,
                    "flow_version_modified_by": "z1XOnbanTRCUWuf5duKUcQ",
                    "flow_version_last_modified_time": "2026-07-17T06:54:31Z",
                }
            ],
        },
        # `channel_source` is returned for some flows only.
        {
            "flow_id": "zwKiV80hQ7CwRg9BEm0Bvw",
            "flow_name": "US_Email",
            "flow_description": "Production",
            "channel": "email",
            "channel_source": "email_address",
            "status": "published",
            "last_modified_time": "2026-07-13T14:06:03Z",
            "entry_points": [{"email_address": "support@example.com"}],
            "flow_versions": [],
        },
    ]
    expected_decoded_csv_data = (
        "flow_id,flow_name,flow_description,channel,channel_source,status,"
        "modified_by,last_modified_time,entry_points,flow_versions\r\n"
        "C_48bKGdQwC1FfSZPwdETg,UK_SN_Voice,,voice,,published,"
        "z1XOnbanTRCUWuf5duKUcQ,2026-07-17T06:54:31Z,"
        '"[{""entry_number"": ""+17812176128""}]",'
        '"[{""flow_version_id"": ""EWg5URJZRXKwfbLJpeJWyA"", '
        '""flow_version_description"": ""Version 1"", '
        '""flow_version_status"": ""published"", ""flow_version"": 1, '
        '""flow_version_modified_by"": ""z1XOnbanTRCUWuf5duKUcQ"", '
        '""flow_version_last_modified_time"": ""2026-07-17T06:54:31Z""}]"\r\n'
        "zwKiV80hQ7CwRg9BEm0Bvw,US_Email,Production,email,email_address,"
        "published,,2026-07-13T14:06:03Z,"
        '"[{""email_address"": ""support@example.com""}]",[]\r\n'
    )
    test_common.test_csv_asset(
        flow.flows_csv, flows_json, expected_decoded_csv_data
    )


def test_flows_s3() -> None:
    """Tests the asset `flows_s3`."""
    test_common.test_s3_asset(flow.flows_s3, "/zoom/flows.csv.gz")


def test_flows_table() -> None:
    """Tests the asset `flows_table`."""
    test_common.test_table_asset(flow.flows_table, "flows")


def test_flows_json() -> None:
    """Tests the asset `flows_json`."""
    repeated = {"flow_id": "Vpx1NTxaTQ-7ir6cgY3_rg"}
    test_common.test_json_asset(
        flow.flows_json,
        # The same record on both sides of a page boundary.
        [repeated, repeated],
        _zoom_api.ResultSetRequest(
            endpoint="/contact_center/flows",
            array_key="flows",
            page_size=_constants.MaxPageSize.MEDIUM,
        ),
        expected_records=[repeated],
    )


def test_flows_json_rejects_an_empty_result_set() -> None:
    """Tests that an empty result set raises."""
    test_common.test_json_asset_rejects_an_empty_result_set(flow.flows_json)
