"""Universal Warehouses' hourly D2C report and its zipped pick slip
report."""

from typing import Final

from sharkninja.vendor_email import _feeds

# A whole address, so only Universal's report mailer can feed the table.
SENDERS: Final[tuple[str, ...]] = ("donotreply@universalwarehouses.com",)

_D2C_COLUMNS: Final = (
    _feeds.Column("description"),
    _feeds.Column("customer", comment="PII: consumer name on D2C rows"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column(
        "ship_to_state", comment="PII: consumer address on D2C rows"
    ),
    _feeds.Column("routing_received_date"),
    _feeds.Column("shipment_create_date"),
    _feeds.Column("ship_to_city", comment="PII: consumer address on D2C rows"),
    _feeds.Column("carrier"),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("status"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("order_end_date"),
    _feeds.Column("departure_time"),
    # Sent as `PickSlip`. Fivetran split the name.
    _feeds.Column("pickslip", name="pick_slip"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column(
        "customer_po", comment="PII: consumer order number on D2C rows"
    ),
    _feeds.Column(
        "tracking_numbers",
        comment="PII: consumer parcel tracking number on D2C rows",
    ),
    _feeds.Column("total_cartons", "NUMBER(38,0)"),
    _feeds.Column(
        "ship_to_address", comment="PII: consumer address on D2C rows"
    ),
    _feeds.Column("original_total_cartons", "NUMBER(38,0)"),
    _feeds.Column("original_appt"),
    _feeds.Column("current_appt"),
    _feeds.Column("item_number"),
    _feeds.Column("reason_code"),
    _feeds.Column("event_id"),
    _feeds.Column("load_id"),
    _feeds.Column("trailer_id"),
    _feeds.Column("routing_status"),
    # Sent as `PickSlipShipDate`. Fivetran split the name.
    _feeds.Column("pickslipshipdate", name="pick_slip_ship_date"),
    _feeds.Column("customer_code"),
    _feeds.Column("bol_num"),
    # Sent as `ProNum`. Fivetran split the name.
    _feeds.Column("pronum", name="pro_num"),
)

D2C: Final = _feeds.Feed(
    feed_id="universal_d2c_report",
    vendor="Universal",
    description="D2C report",
    aliases=("smarketing+universaldtcpick@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("uw_sn_d2creport_*.csv",),
    file_format="csv",
    columns=_D2C_COLUMNS,
    # Hourly: p99 gap 1.1 h, longest 2.0 h over 38 days.
    max_hours_stale=4,
    cadence="hourly, every day",
    identity_column="customer",
)

_PICKSLIP_COLUMNS: Final = (
    # Sent as `PickSlip` in the D2C report. Fivetran split the name.
    _feeds.Column("pickslip", name="pick_slip"),
    _feeds.Column("carrier"),
    _feeds.Column("description"),
    _feeds.Column("bol_num"),
    # Sent as `ProNum` in the D2C report. Fivetran split the name.
    _feeds.Column("pronum", name="pro_num"),
    _feeds.Column("customer"),
    _feeds.Column("customer_po"),
    _feeds.Column("item_number"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("total_cartons", "NUMBER(38,0)"),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("original_total_cartons", "NUMBER(38,0)"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("load_id"),
    _feeds.Column("current_appt"),
    _feeds.Column("original_appt"),
    _feeds.Column("status"),
    _feeds.Column("reason_code"),
    _feeds.Column("departure_time"),
    _feeds.Column("tracking_numbers"),
    _feeds.Column("event_id"),
    _feeds.Column("trailer_id"),
    _feeds.Column("shipment_create_date"),
    _feeds.Column("order_end_date"),
    _feeds.Column("routing_received_date"),
    _feeds.Column("routing_status"),
    # Sent as `PickSlipShipDate` in the D2C report.
    _feeds.Column("pickslipshipdate", name="pick_slip_ship_date"),
    _feeds.Column("customer_code"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("ship_to_address"),
    _feeds.Column("ship_to_state"),
)

PICKSLIP: Final = _feeds.Feed(
    feed_id="universal_pickslip",
    vendor="Universal",
    description="pick slip report",
    # Universal sends it to the bare mailbox, so its sender routes it.
    # Mail to the D2C alias still routes by alias.
    aliases=(),
    senders=SENDERS,
    attachment_globs=("uw_sn_pickslipreport_*.zip",),
    file_format="zip",
    columns=_PICKSLIP_COLUMNS,
    # Fivetran gaps: p99 1.0 h, longest 3.0 h.
    max_hours_stale=6,
    cadence="hourly, every day",
    member_format="csv",
    member_globs=("uw_sn_pickslipreport_*.csv",),
    # B2B rows name the retailer; D2C rows say `D2C`.
    identity_column="customer",
)

FEEDS: Final = (D2C, PICKSLIP)
