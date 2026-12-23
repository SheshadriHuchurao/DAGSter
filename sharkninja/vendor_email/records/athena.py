"""Athena's hourly Real Available Stock B2C: stock per EMEA warehouse and
SKU. Athena mails no plus-alias, so the feed is sender-routed."""

from typing import Final

from sharkninja.vendor_email import _feeds

_COLUMNS: Final = (
    _feeds.Column("warehousename", name="warehouse_name"),
    _feeds.Column("skucode", name="sku_code"),
    _feeds.Column("inflight_qty", name="in_flight_qty"),
    _feeds.Column("skudescription", name="sku_description"),
    _feeds.Column("stocklevel", name="stock_level"),
    _feeds.Column("lastalert", name="last_alert"),
    _feeds.Column("actual_stock"),
    _feeds.Column("lasterpsync", name="last_erp_sync"),
    _feeds.Column("lastintershopsync", name="last_intershop_sync"),
)

FEED: Final = _feeds.Feed(
    feed_id="athena_stock",
    vendor="Athena",
    description="real available stock B2C",
    aliases=(),
    # The sender is the only gate of a sender-routed feed, so it is the
    # whole address of SharkNinja's own platform.
    senders=("no_reply@sharkninja.com",),
    attachment_globs=("real available stock b2c.csv",),
    file_format="csv",
    columns=_COLUMNS,
    # Every hour, every day: p99 gap 1.1 h over 38 days.
    max_hours_stale=4,
    cadence="every hour, every day",
)

FEEDS: Final = (FEED,)
