"""Metro Supply Chain's Canada D2C pick slip report. Metro stopped sending
it on 2026-07-02. The feed loads any resumed delivery."""

from typing import Final

from sharkninja.vendor_email import _feeds

_PII: Final = "PII: consumer name, address or order reference on D2C rows"

_CANADA_D2C_COLUMNS: Final = (
    _feeds.Column("pickslip"),
    _feeds.Column("order_end_date", "DATE"),
    _feeds.Column("item_desc"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("carrier"),
    _feeds.Column("customer_scheduled_ship_date", "DATE"),
    _feeds.Column("item"),
    _feeds.Column("status"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("customer_po", comment=_PII),
    _feeds.Column("description"),
    _feeds.Column("departure_time", "DATE"),
    _feeds.Column("customer", comment=_PII),
    _feeds.Column("shipment_create_date", "DATE"),
    _feeds.Column(
        "pro_tracking_",
        comment="PII: consumer parcel tracking number on D2C rows",
    ),
    _feeds.Column("trailer_id"),
)

CANADA_D2C: Final = _feeds.Feed(
    feed_id="metro_canada_pickslip_d2c",
    vendor="Metro Supply Chain (Canada)",
    description="D2C (ecomm) pick slip report",
    aliases=("smarketing+metrocandtcpick@sharkninja.com",),
    # A whole address, so only Metro's BI mailer can feed the table.
    senders=("metrobi@metroscg.com",),
    attachment_globs=("sharkninja_ecomm_pickslip-*.csv",),
    file_format="csv",
    columns=_CANADA_D2C_COLUMNS,
    # Every 2 h until 2026-07-02. No staleness: a stopped feed never alerts.
    max_hours_stale=None,
    cadence="every two hours until 2026-07-02, then stopped",
)

FEEDS: Final = (CANADA_D2C,)
