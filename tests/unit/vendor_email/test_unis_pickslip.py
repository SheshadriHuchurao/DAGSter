"""Tests the UNIS feed against its Snowflake tables: 38 data columns,
sheet `data`, and a delivery about every two hours."""

from typing import Final

from sharkninja.vendor_email.records import unis
from tests.unit.vendor_email import _helpers

_FIVETRAN_COLUMNS: Final = (
    "pickslip order_end_date load_id retailer carrier "
    "customer_scheduled_ship_date status pro_ original_total_cartons "
    "total_value description customer ship_to_state total_cartons "
    "routing_status reason_code total_units original_total_units "
    "reschedulereason ship_to_city item customer_po ship_to "
    "routing_received_date appointment_rescheduled retailer_group bol_ "
    "original_total_value trailer_id original_appt shipment_create_date "
    "inyardtime departure_time current_appt entryticketid "
    "appointment_reason gate_check_out_time pickedtime"
).split()
_SAMPLE_NAME: Final = (
    "Pick Slip Status Report_20261007103000_2026-10-07_"
    "03300030515.446411580316255.xlsx"
)


# The header row of a live delivery (2026-09-01), as UNIS sends it.
_LIVE_HEADERS: Final = (
    "PICKSLIP",
    "RETAILER",
    "CARRIER",
    "DESCRIPTION",
    "BOL#",
    "PRO#",
    "Retailer Group",
    "CUSTOMER",
    "ITEM",
    "CUSTOMER_PO",
    "ORIGINAL_TOTAL_UNITS",
    "ORIGINAL_TOTAL_CARTONS",
    "ORIGINAL_TOTAL_VALUE",
    "TOTAL_UNITS",
    "TOTAL_CARTONS",
    "TOTAL_VALUE",
    "LOAD_ID",
    "TRAILER_ID",
    "SHIPMENT_CREATE_DATE",
    "CUSTOMER_SCHEDULED_SHIP_DATE",
    "ORDER_END_DATE",
    "ROUTING_RECEIVED_DATE",
    "CURRENT_APPT",
    "ORIGINAL_APPT",
    "DEPARTURE_TIME",
    "ROUTING_STATUS",
    "STATUS",
    "REASON_CODE",
    "Appointment Rescheduled",
    "PICKEDTIME",
    "INYARDTIME",
    "ENTRYTICKETID",
    "Gate Check Out Time",
    "RESCHEDULEREASON",
    "SHIP TO",
    "SHIP TO STATE",
    "SHIP TO CITY",
    "appointmentReason",
)
LIVE_HEADERS: Final = ((unis.FEED, _LIVE_HEADERS),)


def test_columns_are_the_fivetran_tables_in_order() -> None:
    """The dbt repoint is then a source swap with no renames."""
    assert [column.name for column in unis.FEED.columns] == _FIVETRAN_COLUMNS
    renamed = {
        column.name: column.header
        for column in unis.FEED.columns
        if column.header != column.name
    }
    assert renamed == {"appointment_reason": "appointmentreason"}


def test_a_real_delivery_loads_once_on_both_census_aliases() -> None:
    """A census delivery has both aliases on one message. It loads once,
    under the flow alias."""
    decision = _helpers.decide(
        "WiseSys@unisco.com",
        (
            "smarketing+unisfontdtcpick@sharkninja.com",
            "smarketing+unis@sharkninja.com",
        ),
        _SAMPLE_NAME,
    )
    assert (decision.action, decision.feed, decision.alias) == (
        "load",
        unis.FEED,
        "smarketing+unis@sharkninja.com",
    )


def test_either_census_alias_alone_still_loads() -> None:
    """The connector alias is UNIS's too, so mail reaching only one of
    them loads rather than being quarantined or ignored."""
    for alias in unis.FEED.aliases:
        decision = _helpers.decide(
            "wisesys@unisco.com", (alias,), _SAMPLE_NAME
        )
        assert (decision.feed, decision.alias) == (unis.FEED, alias)


def test_the_table_marks_its_pii_columns() -> None:
    """D2C pick slips hold consumer names and addresses. Masking finds the
    columns by their comment."""
    comments = {column.name: column.comment for column in unis.FEED.columns}
    for column in (
        "customer",
        "ship_to_state",
        "ship_to_city",
        "customer_po",
        "ship_to",
    ):
        assert comments[column].startswith("PII: ")
