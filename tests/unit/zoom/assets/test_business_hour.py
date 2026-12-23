"""In this module are tests for the module `business_hour`."""

import pytest

from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import business_hour
from tests.unit.zoom.assets import _common as test_common


def test_business_hours_csv() -> None:
    """Tests the asset `business_hours_csv`."""
    business_hours_json = [
        {
            "business_hour_id": "66ZjSQ7YTOescnINN_4vog",
            "business_hour_name": "Default Business hours",
            "timezone": "America/New_York",
            "account_default": True,
            "queues_count": 1,
            "flows_count": 1,
            "hours": {
                "hour_type": 2,
                "custom_hours": [
                    {
                        "day_of_week": 1,
                        "custom_hour_type": 2,
                        "custom_hour_ranges": [
                            {"start_time": "09:00", "end_time": "18:00"}
                        ],
                    }
                ],
            },
        },
        # An always-open set carries no custom hours.
        {
            "business_hour_id": "kV9aR7Jt2QmEXfBcUz4LpA",
            "business_hour_name": "24/7",
            "timezone": "Europe/London",
            "account_default": False,
            "queues_count": 0,
            "flows_count": 0,
            "hours": {"hour_type": 1, "custom_hours": []},
        },
    ]
    expected_decoded_csv_data = (
        "business_hour_id,business_hour_name,timezone,account_default,"
        "queues_count,flows_count,hour_type,custom_hours\r\n"
        "66ZjSQ7YTOescnINN_4vog,Default Business hours,America/New_York,"
        "True,1,1,2,"
        '"[{""day_of_week"": 1, ""custom_hour_type"": 2, '
        '""custom_hour_ranges"": [{""start_time"": ""09:00"", '
        '""end_time"": ""18:00""}]}]"\r\n'
        "kV9aR7Jt2QmEXfBcUz4LpA,24/7,Europe/London,False,0,0,1,[]\r\n"
    )
    test_common.test_csv_asset(
        business_hour.business_hours_csv,
        business_hours_json,
        expected_decoded_csv_data,
    )


def test_business_hours_csv_without_hours() -> None:
    """Tests the asset `business_hours_csv` when `hours` is absent.

    Emptying the children would publish a row whose opening times are
    all null behind a green run, with the last good CSV already
    overwritten in S3, so an absent object raises instead.
    """
    business_hours_json = [
        {
            "business_hour_id": "66ZjSQ7YTOescnINN_4vog",
            "business_hour_name": "No hours",
        }
    ]
    with pytest.raises(KeyError, match='"hours" is absent'):
        business_hour.business_hours_csv(business_hours_json)


def test_business_hours_csv_with_unexpected_hours() -> None:
    """Tests the asset `business_hours_csv` when `hours` is not an object.

    Zoom documents `hours` as an object, and this module extracts its
    children into their own columns. Were Zoom to return an array
    instead, emptying those columns would publish nulls behind a green
    run, so the asset fails loudly instead.
    """
    business_hours_json = [
        {
            "business_hour_id": "kV9aR7Jt2QmEXfBcUz4LpA",
            "business_hour_name": "List hours",
            "timezone": "Europe/London",
            "account_default": False,
            "queues_count": 0,
            "flows_count": 0,
            "hours": [{"hour_type": 1}],
        }
    ]
    with pytest.raises(TypeError, match='"hours" is a list'):
        business_hour.business_hours_csv(business_hours_json)


def test_business_hours_s3() -> None:
    """Tests the asset `business_hours_s3`."""
    test_common.test_s3_asset(
        business_hour.business_hours_s3, "/zoom/business-hours.csv.gz"
    )


def test_business_hours_table() -> None:
    """Tests the asset `business_hours_table`."""
    test_common.test_table_asset(
        business_hour.business_hours_table, "business_hours"
    )


def test_business_hours_json() -> None:
    """Tests the asset `business_hours_json`."""
    repeated = {"business_hour_id": "cu7y5sqFS7mxJrEGX3cuow"}
    test_common.test_json_asset(
        business_hour.business_hours_json,
        # The same record on both sides of a page boundary.
        [repeated, repeated],
        _zoom_api.ResultSetRequest(
            endpoint="/contact_center/business_hours",
            array_key="business_hours",
            page_size=_constants.MaxPageSize.MEDIUM,
        ),
        expected_records=[repeated],
    )


def test_business_hours_json_rejects_an_empty_result_set() -> None:
    """Tests that an empty result set raises."""
    test_common.test_json_asset_rejects_an_empty_result_set(
        business_hour.business_hours_json
    )
