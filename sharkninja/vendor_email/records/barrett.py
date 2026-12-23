"""Barrett D2C reports (account 2350): pending and shipped share one table.
A column that one report lacks is optional."""

from typing import Final

from sharkninja.vendor_email import _feeds

# A whole address, so only Barrett's report mailer can feed the table.
SENDERS: Final[tuple[str, ...]] = ("reports@barrettnotify.us",)

_D2C_COLUMNS: Final = (
    _feeds.Column("entry_date", "TIMESTAMP_TZ"),
    # Sent as `Ship To Addr1`. Fivetran split the name.
    _feeds.Column(
        "ship_to_addr1",
        name="ship_to_addr_1",
        comment="PII: consumer address on D2C rows",
    ),
    _feeds.Column(
        "ship_to_state", comment="PII: consumer address on D2C rows"
    ),
    _feeds.Column("item_description"),
    _feeds.Column("item"),
    _feeds.Column("ship_to_name", comment="PII: consumer name on D2C rows"),
    _feeds.Column("carrier"),
    _feeds.Column(
        "ship_to_zip",
        comment="PII: consumer address on D2C rows",
    ),
    _feeds.Column("delivery_service", optional=True),
    _feeds.Column("ship_to_city", comment="PII: consumer address on D2C rows"),
    _feeds.Column(
        "reference", comment="PII: consumer order number on D2C rows"
    ),
    _feeds.Column("expected_ship_date", "TIMESTAMP_TZ", optional=True),
    _feeds.Column("quantity", "NUMBER(38,0)", optional=True),
    _feeds.Column("weight", "FLOAT", optional=True),
    # Sent as `CartonID`. Fivetran split the name.
    _feeds.Column("cartonid", name="carton_id", optional=True),
    # Sent as `Barrett OrderID`. Fivetran split the name.
    _feeds.Column(
        "barrett_orderid",
        name="barrett_order_id",
        comment="PII: consumer order number on D2C rows",
    ),
    _feeds.Column("uom", optional=True),
    # Sent as `Dims (LxWxH)`. Fivetran split the name.
    _feeds.Column("dims_lxwxh_", name="dims_lx_wx_h_", optional=True),
    # Sent as `Channel (HPTC12)`. Fivetran split the name.
    _feeds.Column("channel_hptc12_", name="channel_hptc_12_"),
    _feeds.Column("facility"),
    _feeds.Column("date_shipped", "TIMESTAMP_TZ", optional=True),
    _feeds.Column("ship_type", optional=True),
    _feeds.Column("ship_terms", optional=True),
    _feeds.Column("cust_id"),
    _feeds.Column("req_ship_date", "TIMESTAMP_TZ", optional=True),
    _feeds.Column("comments", optional=True),
    _feeds.Column("status", optional=True),
    # Sent as `Trading Partner (HPTC11)`. Fivetran split the name.
    _feeds.Column("trading_partner_hptc11_", name="trading_partner_hptc_11_"),
    _feeds.Column(
        "trackingno_pro_",
        optional=True,
        comment="PII: consumer parcel tracking number on D2C rows",
    ),
    _feeds.Column("arrive_by", optional=True),
    _feeds.Column("qty_ordered", optional=True),
    _feeds.Column("po", comment="PII: consumer order number on D2C rows"),
    _feeds.Column("cancel_date", optional=True),
    _feeds.Column("serial_number", optional=True),
    _feeds.Column("lot_number", optional=True),
)

D2C: Final = _feeds.Feed(
    feed_id="barrett_orders_d2c",
    vendor="Barrett",
    description="D2C pending orders and shipped order summary",
    aliases=("smarketing+barretdtcorders@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=(
        "2350 pending orders *.xlsx",
        "2350 shipped order summary *.xls",
    ),
    file_format="xlsx",
    columns=_D2C_COLUMNS,
    # Pending orders every ~2 h: p99 gap 2.3 h, longest 3.8 h over 38 days.
    max_hours_stale=6,
    cadence="about every two hours, every day",
    sheets=("sheet1",),
)

FEEDS: Final = (D2C,)
