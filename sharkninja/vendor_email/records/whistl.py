"""Whistl UK's B2B pick slip report from Northampton and Wellingborough.
Whistl mails no plus-alias, so the feed is sender-routed."""

from typing import Final

from sharkninja.vendor_email import _feeds

# The feed is sender-routed, so this whole address is its only gate.
SENDERS: Final[tuple[str, ...]] = ("no-reply@whistl.co.uk",)

_COLUMNS: Final = (
    _feeds.Column("item_desc"),
    _feeds.Column("status"),
    _feeds.Column("qty_short", "NUMBER(38,0)"),
    _feeds.Column("shipment_create_date", "TIMESTAMP_NTZ"),
    _feeds.Column("departure_date", "TIMESTAMP_NTZ"),
    # Sent as `SHIP_TO_ADDRESS1`. Fivetran split the name.
    _feeds.Column("ship_to_address1", name="ship_to_address_1"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    # NUMBER in the legacy table, but Wellingborough sends a `C` shipment
    # number, which a number column would load as NULL.
    _feeds.Column("sn_shipment_number"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("item"),
    _feeds.Column("customer_name"),
    _feeds.Column("customer_po"),
    _feeds.Column("booking_reference"),
    _feeds.Column("ship_to_country"),
    _feeds.Column("carrier"),
    _feeds.Column("delivery_note_number"),
    _feeds.Column("carrier_reference_number"),
    _feeds.Column("original_total_value"),
    _feeds.Column("original_total_cartons"),
    _feeds.Column("total_cartons"),
    _feeds.Column("total_value"),
    _feeds.Column("trailer_id"),
    _feeds.Column("small_parcel_tracking"),
    _feeds.Column("booking_window_start_date"),
    _feeds.Column("booking_window_end_date"),
    _feeds.Column("current_booking_collection_date"),
    _feeds.Column("original_booking_collection_date"),
    _feeds.Column("appointment_request_date"),
    _feeds.Column("driver_arrival"),
    _feeds.Column("routing_status"),
    _feeds.Column("reason_code"),
)

FEED: Final = _feeds.Feed(
    feed_id="whistl_pickslip",
    vendor="Whistl",
    description="B2B pick slip report",
    # Whistl mails no plus-alias: sender-routed.
    aliases=(),
    senders=SENDERS,
    attachment_globs=(
        "b2bpickslipreport_northampton_*.csv",
        "b2bpickslipreport_well_*.csv",
    ),
    file_format="csv",
    columns=_COLUMNS,
    # The live dates are ISO, which reads in either order. A numeric date
    # from a UK system would be day-first.
    day_first=True,
    # Every ~2 h per site: p99 gap 2.0 h, longest 6.0 h over 38 days.
    max_hours_stale=8,
    cadence="about every two hours from each site, every day",
)

FEEDS: Final = (FEED,)
