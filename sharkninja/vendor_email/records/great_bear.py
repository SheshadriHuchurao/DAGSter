"""Great Bear's twice-daily order status report, which replaces the
SharePoint table PICKSLIPS.GBPICK."""

from typing import Final

from sharkninja.vendor_email import _feeds

# Great Bear sends from a person's mailbox, so that address is the gate.
SENDERS: Final[tuple[str, ...]] = ("steve.hamilton@greatbear.co.uk",)

_COLUMNS: Final = (
    _feeds.Column("original_booking_collection_date"),
    _feeds.Column("departure_date"),
    # The live CSV no longer carries this. It holds history only.
    _feeds.Column("total_units", optional=True),
    _feeds.Column("current_booking_collection_date"),
    _feeds.Column("routing_status"),
    _feeds.Column("small_parcel_tracking"),
    _feeds.Column("shipment_number", "NUMBER(38,0)"),
    _feeds.Column("item_description"),
    _feeds.Column("item"),
    _feeds.Column("driver_arrival"),
    _feeds.Column("original_total_units"),
    _feeds.Column("carrier"),
    _feeds.Column("total_order_value_shipped"),
    _feeds.Column("customer_name"),
    _feeds.Column("original_total_value"),
    _feeds.Column("booking_window_start_date"),
    _feeds.Column("status"),
    _feeds.Column("booking_window_end_date"),
    _feeds.Column("customer_po"),
    _feeds.Column("trailer_id"),
    _feeds.Column("delivery_note_number", "NUMBER(38,0)"),
    _feeds.Column("qty_short_shipped"),
    _feeds.Column("total_cartons_shipped"),
    _feeds.Column("booking_reference"),
    _feeds.Column("shipment_create_date"),
    _feeds.Column("original_total_cartons"),
    _feeds.Column("carrier_reference_number"),
    _feeds.Column("total_units_shipped"),
    _feeds.Column("delivery_date"),
    _feeds.Column("appointment_request_date"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("ship_to_address"),
    _feeds.Column("ship_to_country"),
    _feeds.Column("reason_code"),
)

FEED: Final = _feeds.Feed(
    feed_id="great_bear_order_status",
    vendor="Great Bear",
    description="order status report",
    aliases=("smarketing+gbpick@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("shark order status - draft.csv",),
    file_format="csv",
    columns=_COLUMNS,
    # Every 12 h: p99 gap 12.1 h over 38 days.
    max_hours_stale=36,
    cadence="twice a day, every day",
)

FEEDS: Final = (FEED,)
