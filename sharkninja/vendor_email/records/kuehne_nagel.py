"""Kuehne+Nagel Poland's daily pick slip workbook, which replaces
PICKSLIPS.KNPICK. Naive TIMESTAMP_TZ values load as UTC."""

from typing import Final

from sharkninja.vendor_email import _feeds

# Whole addresses: Kuehne+Nagel's SAP BI mailer, and their IT specialist,
# who sends resends by hand.
SENDERS: Final[tuple[str, ...]] = (
    "sapbi_donotreply@kuehne-nagel.com",
    "marcin.kret@kuehne-nagel.com",
)

_COLUMNS: Final = (
    _feeds.Column("item_desc"),
    _feeds.Column("booking_referenece"),
    _feeds.Column("customer_name"),
    _feeds.Column("carrier"),
    _feeds.Column("carrier_reference_number"),
    _feeds.Column("booking_window_end_date_", "TIMESTAMP_TZ"),
    _feeds.Column("original_total_cartons", "FLOAT"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("qty_short", "NUMBER(38,0)"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("ship_to_country"),
    _feeds.Column("shipment_create_date", "TIMESTAMP_TZ"),
    _feeds.Column("original_booking_collection_date"),
    _feeds.Column("departure_date", "TIMESTAMP_TZ"),
    _feeds.Column("appointment_request_date_"),
    _feeds.Column("total_cartons", "FLOAT"),
    # The live workbook no longer carries this. It holds history only.
    _feeds.Column("routing_status", optional=True),
    # Sent as `ship_to_address1`. Fivetran split the name.
    _feeds.Column("ship_to_address1", name="ship_to_address_1"),
    _feeds.Column("booking_window_start_date_", "TIMESTAMP_TZ"),
    _feeds.Column("reason_code"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("driver_arrival", "TIMESTAMP_TZ"),
    _feeds.Column("sn_shipment_number_"),
    _feeds.Column("item"),
    _feeds.Column("lngdsc_shpsts"),
    _feeds.Column("customer_po"),
    _feeds.Column("samll_parcel_tracking_"),
    _feeds.Column("delivry_note_number"),
    _feeds.Column("trailer_id"),
    _feeds.Column(
        "current_booking_collection_date_late_delivery_date", "TIMESTAMP_TZ"
    ),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("delivery_appointment", "TIMESTAMP_TZ"),
    _feeds.Column("status"),
    _feeds.Column("actual_delivery_date", "TIMESTAMP_TZ"),
)

FEED: Final = _feeds.Feed(
    feed_id="kn_pickslip",
    vendor="Kuehne+Nagel",
    description="pick slip report",
    aliases=("smarketing+knpick@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("pickslip_pl*.xlsx", "knpl_sn - pickslip*.xlsx"),
    file_format="xlsx",
    columns=_COLUMNS,
    # 30 deliveries in 38 days: p99 gap 96 h.
    max_hours_stale=120,
    cadence="about daily, with gaps of up to four days",
    sheets=("raport 1",),
)

FEEDS: Final = (FEED,)
