"""DHL Supply Chain Mexico's retail pick slip report, which replaces the
SharePoint table PICKSLIPS.DHPICK. Routing ignores its three logos."""

from typing import Final

from sharkninja.vendor_email import _feeds

# A whole address, so only DHL Mexico's report mailer can feed the table.
SENDERS: Final[tuple[str, ...]] = (
    "mxtransformacion4.processassistant@dhl.com",
)

_COLUMNS: Final = (
    _feeds.Column("pickslip"),
    _feeds.Column("order_end_date"),
    _feeds.Column("load_id"),
    _feeds.Column("item_desc"),
    _feeds.Column("carrier"),
    _feeds.Column("delivery_appointment"),
    _feeds.Column("customer_scheduled_ship_date"),
    _feeds.Column("status"),
    _feeds.Column("original_total_cartons", "FLOAT"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("ship_to_state"),
    _feeds.Column("customer"),
    _feeds.Column("delivery_date_time"),
    _feeds.Column("shipment_create_date"),
    _feeds.Column("departure_date"),
    _feeds.Column("total_cartons", "FLOAT"),
    _feeds.Column("routing_status"),
    _feeds.Column("reason_code"),
    _feeds.Column("original_appt"),
    _feeds.Column("total_units", "FLOAT"),
    _feeds.Column("original_total_units", "FLOAT"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("item"),
    _feeds.Column("customer_po"),
    # Sent as `SHIP_TO_ADRESS1`. Fivetran split the name.
    _feeds.Column("ship_to_adress1", name="ship_to_adress_1"),
    _feeds.Column("original_total_value"),
    _feeds.Column("current_appt"),
    _feeds.Column("qty_short"),
    _feeds.Column("trailer_id"),
    _feeds.Column("cancel_re"),
    _feeds.Column("bol_"),
    _feeds.Column("pro_"),
    _feeds.Column("status_entrega"),
    _feeds.Column("routing_received_date"),
    _feeds.Column("driver_arrival"),
    _feeds.Column("driver_exit"),
    _feeds.Column("small_parcel_tracking_number"),
)

FEED: Final = _feeds.Feed(
    feed_id="dh_pickslip",
    vendor="DHL Mexico",
    description="retail pick slip report",
    aliases=("smarketing+dhpick@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("retail_pickslip_report_*.csv",),
    file_format="csv",
    columns=_COLUMNS,
    # Every ~2 h, fewer at weekends: p99 gap 10.0 h over 38 days, one 96 h
    # outage.
    max_hours_stale=24,
    cadence="about every two hours, less often at weekends",
)

FEEDS: Final = (FEED,)
