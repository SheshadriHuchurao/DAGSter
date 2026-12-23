"""Motivational's pick slip reports for Chino (MTN, 142) and Southaven
(MSH, 2502). Each site sends a D2C and a B2B report: four feeds."""

from typing import Final

from sharkninja.vendor_email import _feeds

# A whole address, so nobody else at mfals.com can feed the tables.
SENDERS: Final[tuple[str, ...]] = ("reports@mfals.com",)

_MTN_D2C_COLUMNS: Final = (
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("load_id"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("description"),
    _feeds.Column("customer_scheduled_ship_date", "DATE"),
    _feeds.Column("total_cartons", "NUMBER(38,0)"),
    _feeds.Column("shipment_create_date", "TIMESTAMP_NTZ"),
    _feeds.Column("ship_to_city", comment="PII: consumer address on D2C rows"),
    _feeds.Column("pickslip"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("departure_time", "TIMESTAMP_NTZ"),
    _feeds.Column(
        "customer_po", comment="PII: consumer order number on D2C rows"
    ),
    _feeds.Column("item"),
    # Sent as `ship_to_address1`. Fivetran split the name.
    _feeds.Column(
        "ship_to_address1",
        name="ship_to_address_1",
        comment="PII: consumer address on D2C rows",
    ),
    _feeds.Column("order_end_date", "DATE"),
    _feeds.Column(
        "ship_to_state", comment="PII: consumer address on D2C rows"
    ),
    _feeds.Column("carrier"),
    _feeds.Column("event_id", "NUMBER(38,0)"),
    _feeds.Column("total_pallets", "NUMBER(38,0)"),
    _feeds.Column("trailer_id"),
    _feeds.Column("original_total_cartons", "NUMBER(38,0)"),
    _feeds.Column(
        "tracking_numbers",
        comment="PII: consumer parcel tracking number on D2C rows",
    ),
    _feeds.Column("bol"),
    _feeds.Column("customer", comment="PII: consumer name on D2C rows"),
    _feeds.Column("status"),
    _feeds.Column("original_appt", "DATE"),
    _feeds.Column("pro"),
    _feeds.Column("reason_code"),
    _feeds.Column("routing_status"),
    _feeds.Column("routing_received_date"),
    _feeds.Column("current_appt"),
    _feeds.Column("customer_code"),
)

MTN_D2C: Final = _feeds.Feed(
    feed_id="motivational_mtn_pickslip_d2c",
    vendor="Motivational Chino (142)",
    description="D2C pick slip report",
    # Both are Motivational's, so mail to either alias alone still loads.
    aliases=(
        "smarketing+motivchinodtcpick@sharkninja.com",
        "smarketing+motivmtn@sharkninja.com",
    ),
    senders=SENDERS,
    attachment_globs=("142_pickslip_report_d2c.xlsx",),
    file_format="xlsx",
    columns=_MTN_D2C_COLUMNS,
    # Every ~2 h with an overnight gap: p99 gap 8.1 h, longest 18 h over 38
    # days.
    max_hours_stale=24,
    cadence="about every two hours, with a gap overnight, every day",
    sheets=("worksheet",),
)

_MSH_D2C_COLUMNS: Final = (
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("load_id"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("description"),
    _feeds.Column("customer_scheduled_ship_date", "DATE"),
    _feeds.Column("total_cartons", "NUMBER(38,0)"),
    _feeds.Column("shipment_create_date", "TIMESTAMP_NTZ"),
    _feeds.Column("ship_to_city", comment="PII: consumer address on D2C rows"),
    _feeds.Column("pickslip"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("departure_time", "TIMESTAMP_NTZ"),
    _feeds.Column(
        "customer_po", comment="PII: consumer order number on D2C rows"
    ),
    _feeds.Column("item"),
    # Sent as `ship_to_address1`. Fivetran split the name.
    _feeds.Column(
        "ship_to_address1",
        name="ship_to_address_1",
        comment="PII: consumer address on D2C rows",
    ),
    _feeds.Column("order_end_date", "DATE"),
    _feeds.Column(
        "ship_to_state", comment="PII: consumer address on D2C rows"
    ),
    _feeds.Column("carrier"),
    _feeds.Column("event_id", "NUMBER(38,0)"),
    _feeds.Column("total_pallets", "NUMBER(38,0)"),
    _feeds.Column("trailer_id"),
    _feeds.Column("original_total_cartons", "NUMBER(38,0)"),
    _feeds.Column(
        "tracking_numbers",
        comment="PII: consumer parcel tracking number on D2C rows",
    ),
    _feeds.Column("bol"),
    _feeds.Column("customer", comment="PII: consumer name on D2C rows"),
    _feeds.Column("status"),
    _feeds.Column("original_appt", "DATE"),
    _feeds.Column("reason_code"),
    _feeds.Column("routing_status"),
    _feeds.Column("routing_received_date"),
    _feeds.Column("current_appt"),
    _feeds.Column("customer_code"),
    _feeds.Column("pro"),
)

MSH_D2C: Final = _feeds.Feed(
    feed_id="motivational_msh_pickslip_d2c",
    vendor="Motivational Southaven (2502)",
    description="D2C pick slip report",
    # Both are Motivational's, so mail to either alias alone still loads.
    aliases=(
        "smarketing+motivmsh@sharkninja.com",
        "smarketing+motivsouthdtcpick@sharkninja.com",
    ),
    senders=SENDERS,
    attachment_globs=("2502_pickslip_report_d2c.xlsx",),
    file_format="xlsx",
    columns=_MSH_D2C_COLUMNS,
    # Every ~2 h with an overnight gap: p99 gap 8.0 h, longest 18 h over 38
    # days.
    max_hours_stale=24,
    cadence="about every two hours, with a gap overnight, every day",
    sheets=("worksheet",),
)

# Both sites send the B2B report in one layout.
_B2B_COLUMNS: Final = (
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("load_id"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("routing_status"),
    _feeds.Column("description"),
    _feeds.Column("total_cartons", "NUMBER(38,0)"),
    _feeds.Column("shipment_create_date", "TIMESTAMP_NTZ"),
    _feeds.Column("reason_code"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("pickslip"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("customer_code"),
    _feeds.Column("departure_time", "TIMESTAMP_NTZ"),
    _feeds.Column("customer_po"),
    _feeds.Column("item"),
    # Sent as `ship_to_address1`. Fivetran split the name.
    _feeds.Column("ship_to_address1", name="ship_to_address_1"),
    _feeds.Column("pro"),
    _feeds.Column("ship_to_state"),
    _feeds.Column("carrier"),
    _feeds.Column("event_id", "NUMBER(38,0)"),
    _feeds.Column("total_pallets", "NUMBER(38,0)"),
    _feeds.Column("trailer_id"),
    _feeds.Column("original_total_cartons", "NUMBER(38,0)"),
    _feeds.Column("bol"),
    _feeds.Column("customer"),
    _feeds.Column("status"),
    _feeds.Column("routing_received_date", "TIMESTAMP_TZ"),
    _feeds.Column("customer_scheduled_ship_date", "TIMESTAMP_TZ"),
    _feeds.Column("original_appt", "TIMESTAMP_TZ"),
    _feeds.Column("current_appt", "TIMESTAMP_TZ"),
    _feeds.Column("order_end_date", "TIMESTAMP_TZ"),
)

MTN_B2B: Final = _feeds.Feed(
    feed_id="motivational_mtn_pickslip_b2b",
    vendor="Motivational Chino (142)",
    description="B2B pick slip report with cancels",
    aliases=("smarketing+retailmtn@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("142_pickslip_report_w_cancels_*.xlsx",),
    file_format="xlsx",
    columns=_B2B_COLUMNS,
    # Every ~2 h with an overnight gap: p99 gap 8.1 h, longest 18 h over 38
    # days.
    max_hours_stale=24,
    cadence="about every two hours, with a gap overnight, every day",
    sheets=("worksheet",),
)

MSH_B2B: Final = _feeds.Feed(
    feed_id="motivational_msh_pickslip_b2b",
    vendor="Motivational Southaven (2502)",
    description="B2B pick slip report with cancels",
    aliases=("smarketing+retailmsh@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("2502_pickslip_report_w_cancels_*.xlsx",),
    file_format="xlsx",
    columns=_B2B_COLUMNS,
    # Every ~2 h with an overnight gap: p99 gap 8.0 h, longest 18 h over 38
    # days.
    max_hours_stale=24,
    cadence="about every two hours, with a gap overnight, every day",
    sheets=("worksheet",),
)

FEEDS: Final = (
    MTN_D2C,
    MSH_D2C,
    MTN_B2B,
    MSH_B2B,
)
