"""UNIS Fontana's Pick Slip Status Report: B2B and D2C pick slips in one
workbook. It replaces the email and SharePoint copies of the table."""

from typing import Final

from sharkninja.vendor_email import _feeds

# A whole address, not `@unisco.com`, so nobody else at UNIS can feed
# the table.
SENDERS: Final[tuple[str, ...]] = ("wisesys@unisco.com",)

_COLUMNS: Final = (
    _feeds.Column("pickslip"),
    _feeds.Column("order_end_date", "TIMESTAMP_NTZ"),
    _feeds.Column("load_id"),
    _feeds.Column("retailer"),
    _feeds.Column("carrier"),
    _feeds.Column("customer_scheduled_ship_date", "TIMESTAMP_NTZ"),
    _feeds.Column("status"),
    _feeds.Column("pro_"),
    _feeds.Column("original_total_cartons", "NUMBER(38,0)"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("description"),
    _feeds.Column("customer", comment="PII: consumer name on D2C pick slips"),
    _feeds.Column(
        "ship_to_state", comment="PII: consumer address on D2C pick slips"
    ),
    _feeds.Column("total_cartons", "NUMBER(38,0)"),
    _feeds.Column("routing_status"),
    _feeds.Column("reason_code"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("reschedulereason"),
    _feeds.Column(
        "ship_to_city", comment="PII: consumer address on D2C pick slips"
    ),
    _feeds.Column("item"),
    _feeds.Column(
        "customer_po", comment="PII: consumer order number on D2C pick slips"
    ),
    _feeds.Column(
        "ship_to", comment="PII: consumer name or address on D2C pick slips"
    ),
    _feeds.Column("routing_received_date", "TIMESTAMP_NTZ"),
    _feeds.Column("appointment_rescheduled"),
    _feeds.Column("retailer_group"),
    _feeds.Column("bol_"),
    # FLOAT like `total_value`: an integer type would load every
    # cent-bearing order value as NULL.
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("trailer_id"),
    _feeds.Column("original_appt", "TIMESTAMP_NTZ"),
    _feeds.Column("shipment_create_date", "TIMESTAMP_NTZ"),
    _feeds.Column("inyardtime", "TIMESTAMP_NTZ"),
    _feeds.Column("departure_time", "TIMESTAMP_NTZ"),
    _feeds.Column("current_appt", "TIMESTAMP_NTZ"),
    _feeds.Column("entryticketid"),
    # Sent as `appointmentReason`. Fivetran split the name.
    _feeds.Column("appointmentreason", name="appointment_reason"),
    _feeds.Column("gate_check_out_time", "TIMESTAMP_NTZ"),
    _feeds.Column("pickedtime", "TIMESTAMP_NTZ"),
)

FEED: Final = _feeds.Feed(
    feed_id="unis_pickslip",
    vendor="UNIS Fontana",
    description="pick slip status report",
    # Both are UNIS's, so mail to only one still loads. One attachment is
    # one decision, so mail to both loads once.
    aliases=(
        "smarketing+unis@sharkninja.com",
        "smarketing+unisfontdtcpick@sharkninja.com",
    ),
    senders=SENDERS,
    attachment_globs=("pick slip status report_*.xlsx",),
    file_format="xlsx",
    columns=_COLUMNS,
    # Every ~2 h, 7 days a week: p99 gap 2.2 h over 90 days.
    max_hours_stale=6,
    cadence="about every two hours, every day",
    sheets=("data",),
)

FEEDS: Final = (FEED,)
