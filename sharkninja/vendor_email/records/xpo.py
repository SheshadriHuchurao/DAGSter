"""XPO Europe's pick slip report, which replaces PICKSLIPS.XPOPICK. Each
bracketed header becomes `_<header>_`, as Fivetran named it."""

from typing import Final

from sharkninja.vendor_email import _feeds

# A whole address, so only XPO's Power BI mailer can feed the table.
SENDERS: Final[tuple[str, ...]] = ("powerbi_trs-eu@xpo.com",)

_COLUMNS: Final = (
    _feeds.Column("_original_total_cartons_", "FLOAT"),
    _feeds.Column("_booking_window_end_date_"),
    _feeds.Column("_ship_to_city_"),
    # Sent as `[Ship to Address1]`. Fivetran split the name.
    _feeds.Column("_ship_to_address1_", name="_ship_to_address_1_"),
    _feeds.Column("_departure_date_", "TIMESTAMP_NTZ"),
    _feeds.Column("_customer_po_"),
    _feeds.Column("_ship_to_country_"),
    _feeds.Column("_shipment_create_date_", "TIMESTAMP_NTZ"),
    _feeds.Column("_total_units_", "NUMBER(38,0)"),
    _feeds.Column("_customer_name_"),
    _feeds.Column("_item_"),
    _feeds.Column("_total_value_", "FLOAT"),
    _feeds.Column("_total_cartons_", "FLOAT"),
    _feeds.Column("_booking_window_start_date_"),
    _feeds.Column("_item_description_"),
    _feeds.Column("_carrier_"),
    _feeds.Column("_current_booking_collection_date_", "TIMESTAMP_NTZ"),
    _feeds.Column("_appointment_request_date_", "TIMESTAMP_NTZ"),
    _feeds.Column("_original_booking_collection_date_", "TIMESTAMP_NTZ"),
    _feeds.Column("_original_total_units_", "NUMBER(38,0)"),
    _feeds.Column("_carrier_reference_number_", "NUMBER(38,0)"),
    _feeds.Column("_qty_short_", "NUMBER(38,0)"),
    _feeds.Column("_original_total_value_", "FLOAT"),
    _feeds.Column("_driver_arrival_", "TIMESTAMP_NTZ"),
    _feeds.Column("_status_"),
    _feeds.Column("_shipment_number_"),
    _feeds.Column("_delivery_appointment_"),
    _feeds.Column("_routing_status_"),
    _feeds.Column("_delivery_date_"),
    _feeds.Column("_booking_reference_"),
    # Gone from the export since 2026-09-30. It holds history only.
    _feeds.Column("_trailer_id_", optional=True),
)

FEED: Final = _feeds.Feed(
    feed_id="xpo_pickslip",
    vendor="XPO",
    description="pick slip report",
    aliases=("smarketing+xpopick@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("pick slip *.csv",),
    file_format="csv",
    columns=_COLUMNS,
    # Every ~2 h while the warehouse works: p99 gap 44 h, longest 50 h
    # over 38 days. 120 h covers a holiday weekend with no alert.
    max_hours_stale=120,
    cadence="about every two hours, with gaps of up to two days",
)

FEEDS: Final = (FEED,)
