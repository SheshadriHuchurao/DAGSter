"""GXO CCC's hourly D2C and B2B pick slip status reports."""

from typing import Final

from sharkninja.vendor_email import _feeds

# A whole address, so only GXO's report mailer can feed the table.
SENDERS: Final[tuple[str, ...]] = ("mao_scireports@manh.com",)

_D2C_COLUMNS: Final = (
    _feeds.Column("pickslip"),
    _feeds.Column("order_end_date", "TIMESTAMP_NTZ"),
    _feeds.Column(
        "small_parcel_tracking",
        comment="PII: consumer parcel tracking number on D2C rows",
    ),
    _feeds.Column("carrier"),
    _feeds.Column("customer_scheduled_ship_date", "TIMESTAMP_NTZ"),
    _feeds.Column("status"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("qty_short", "NUMBER(38,0)"),
    _feeds.Column("ship_to_city", comment="PII: consumer address on D2C rows"),
    _feeds.Column("shipment_create_date", "TIMESTAMP_TZ"),
    _feeds.Column("departure_date", "TIMESTAMP_TZ"),
    _feeds.Column("routing_status"),
    # Sent as `ship_to_address1`. Fivetran split the name.
    _feeds.Column(
        "ship_to_address1",
        name="ship_to_address_1",
        comment="PII: consumer address on D2C rows",
    ),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column(
        "ship_to_state", comment="PII: consumer address on D2C rows"
    ),
    _feeds.Column("item"),
    _feeds.Column("routing_received_date", "TIMESTAMP_TZ"),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("driver_arrival"),
    _feeds.Column(
        "customer_po", comment="PII: consumer order number on D2C rows"
    ),
    _feeds.Column("load_id"),
    _feeds.Column("item_desc"),
    _feeds.Column("pro_"),
    _feeds.Column("original_appt"),
    _feeds.Column("total_cartons"),
    _feeds.Column("bol_"),
    _feeds.Column("reason_code"),
    _feeds.Column("trailer_id"),
    _feeds.Column("original_total_cartons"),
    _feeds.Column("current_appt"),
    _feeds.Column("customer", comment="PII: consumer name on D2C rows"),
)

D2C: Final = _feeds.Feed(
    feed_id="gxo_pickslip_d2c",
    vendor="GXO CCC",
    description="D2C pick slip status report",
    aliases=("smarketing+gxodtcpick@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("gxo_ccc_dtc_pickslip_status.xlsx",),
    file_format="xlsx",
    columns=_D2C_COLUMNS,
    # Hourly: p99 gap 1.1 h, longest 1.4 h over 38 days.
    max_hours_stale=4,
    cadence="hourly, every day",
    sheets=("page1 1",),
    identity_column="customer",
)

_B2B_COLUMNS: Final = (
    _feeds.Column("pickslip"),
    _feeds.Column("carrier"),
    _feeds.Column("bol_"),
    _feeds.Column("pro_"),
    _feeds.Column("customer"),
    _feeds.Column("item"),
    _feeds.Column("item_desc"),
    _feeds.Column("customer_po"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("original_total_cartons", "FLOAT"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("total_cartons", "FLOAT"),
    _feeds.Column("qty_short", "NUMBER(38,0)"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("load_id"),
    _feeds.Column("trailer_id"),
    _feeds.Column("small_parcel_tracking"),
    _feeds.Column("customer_scheduled_ship_date", "TIMESTAMP_NTZ"),
    _feeds.Column("order_end_date", "TIMESTAMP_NTZ"),
    _feeds.Column("routing_status"),
    _feeds.Column("status"),
    # Sent as `ship_to_address1` in the D2C report. Fivetran split the name.
    _feeds.Column("ship_to_address1", name="ship_to_address_1"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("ship_to_state"),
    _feeds.Column("shipment_create_date", "TIMESTAMP_NTZ"),
    _feeds.Column("driver_arrival", "TIMESTAMP_NTZ"),
    _feeds.Column("current_appt", "TIMESTAMP_NTZ"),
    _feeds.Column("original_appt", "TIMESTAMP_NTZ"),
    _feeds.Column("departure_date", "TIMESTAMP_NTZ"),
    _feeds.Column("routing_received_date", "TIMESTAMP_NTZ"),
    _feeds.Column("reason_code"),
)

B2B: Final = _feeds.Feed(
    feed_id="gxo_pickslip_b2b",
    vendor="GXO CCC",
    description="B2B pick slip status report",
    # GXO sends it to the bare mailbox, so its sender routes it. The D2C
    # report from the same sender goes to its alias and still routes by alias.
    aliases=(),
    senders=SENDERS,
    attachment_globs=("gxo_ccc_pickslip status.csv",),
    file_format="csv",
    columns=_B2B_COLUMNS,
    # Fivetran gaps: p99 1.0 h, longest 2.0 h.
    max_hours_stale=4,
    cadence="hourly, every day",
    # B2B rows name the retailer; D2C rows name no customer.
    identity_column="customer",
)

FEEDS: Final = (D2C, B2B)
