"""In this module are tests for the module `disposition`."""

from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import disposition
from tests.unit.zoom.assets import _common as test_common


def test_dispositions_csv() -> None:
    """Tests the asset `dispositions_csv`."""
    dispositions_json = [
        {
            "disposition_id": "3cVgIcuNREKog9ChTrtHyQ",
            "disposition_name": "Support-Troubleshooting Unknown",
            "disposition_description": "Consumer had a product issue.",
            "disposition_type": "single",
            "status": "active",
            "queue_count": 0,
            "modified_by": "IGTRVt3gQ2i-WjoUIjeZxw",
            "last_modified_time": "2026-07-13T14:06:03Z",
        },
        # `disposition_description` is empty for about a third of these.
        {
            "disposition_id": "W_VATTk_Q5aW6z5rZtBxAQ",
            "disposition_name": "Inquiry",
            "disposition_description": "",
            "disposition_type": "single",
            "status": "active",
            "queue_count": 0,
            "modified_by": "SUuFfOYjQVG75U9E2dH9qA",
            "last_modified_time": "2026-07-17T06:54:31Z",
        },
    ]
    expected_decoded_csv_data = (
        "disposition_id,disposition_name,disposition_description,"
        "disposition_type,status,queue_count,modified_by,"
        "last_modified_time\r\n"
        "3cVgIcuNREKog9ChTrtHyQ,Support-Troubleshooting Unknown,"
        "Consumer had a product issue.,single,active,0,"
        "IGTRVt3gQ2i-WjoUIjeZxw,2026-07-13T14:06:03Z\r\n"
        "W_VATTk_Q5aW6z5rZtBxAQ,Inquiry,,single,active,0,"
        "SUuFfOYjQVG75U9E2dH9qA,2026-07-17T06:54:31Z\r\n"
    )
    test_common.test_csv_asset(
        disposition.dispositions_csv,
        dispositions_json,
        expected_decoded_csv_data,
    )


def test_dispositions_s3() -> None:
    """Tests the asset `dispositions_s3`."""
    test_common.test_s3_asset(
        disposition.dispositions_s3, "/zoom/dispositions.csv.gz"
    )


def test_dispositions_table() -> None:
    """Tests the asset `dispositions_table`."""
    test_common.test_table_asset(
        disposition.dispositions_table, "dispositions"
    )


def test_dispositions_json() -> None:
    """Tests the asset `dispositions_json`."""
    repeated = {"disposition_id": "3cVgIcuNREKog9ChTrtHyQ"}
    test_common.test_json_asset(
        disposition.dispositions_json,
        # The same record on both sides of a page boundary.
        [repeated, repeated],
        _zoom_api.ResultSetRequest(
            endpoint="/contact_center/dispositions",
            array_key="dispositions",
            page_size=_constants.MaxPageSize.MEDIUM,
        ),
        expected_records=[repeated],
    )


def test_dispositions_json_rejects_an_empty_result_set() -> None:
    """Tests that an empty result set raises."""
    test_common.test_json_asset_rejects_an_empty_result_set(
        disposition.dispositions_json
    )
