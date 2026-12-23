"""DHL MX1's daily inventory snapshot and its cycle count, for SharkNinja
Mexico. The cycle count came once, on 2025-12-01."""

from typing import Final

from sharkninja.vendor_email import _feeds

_COLUMNS: Final = (
    _feeds.Column("description"),
    _feeds.Column("area_code"),
    _feeds.Column("storage_location"),
    _feeds.Column("stocking_unite_of_measure"),
    _feeds.Column("inventory_status"),
    _feeds.Column("storage_zone"),
    _feeds.Column("lote"),
    _feeds.Column("pedimento"),
    _feeds.Column("aging"),
    _feeds.Column("part_number_material"),
    _feeds.Column("unit_quantity", "NUMBER(38,0)"),
    _feeds.Column("load_number_hu"),
    _feeds.Column("received_date"),
)

FEED: Final = _feeds.Feed(
    feed_id="mx1_inventory",
    vendor="DHL MX1",
    description="inventory snapshot",
    aliases=("smarketing+mx1b2binv@sharkninja.com",),
    # A whole address, so only DHL's reporting platform can feed the table.
    senders=("score-noreply@dhl.com",),
    attachment_globs=("snapshot+inventory*.xlsx",),
    file_format="xlsx",
    columns=_COLUMNS,
    # Once a day, every day, about 05:10 UTC: p99 gap 24.0 h.
    max_hours_stale=36,
    cadence="once a day, every day",
    sheets=("snapshot inventory", "snapshot inventory 2"),
)

_CYCLE_COUNT_COLUMNS: Final = (
    _feeds.Column("part_description"),
    _feeds.Column("displayed_uo_m"),
    _feeds.Column("displayed_qty"),
    _feeds.Column("count_created", "FLOAT"),
    _feeds.Column("user_name"),
    _feeds.Column("gain_lost_qty"),
    _feeds.Column("generation_code"),
    _feeds.Column("quantity"),
    _feeds.Column("count_completed", "FLOAT"),
    _feeds.Column("alternate_part"),
    _feeds.Column("count_date", "FLOAT"),
    _feeds.Column("count_batch"),
    _feeds.Column("count_type"),
    _feeds.Column("item_number"),
    _feeds.Column("family"),
    _feeds.Column("mod_usr_id"),
    _feeds.Column("counted_qty"),
    _feeds.Column("location"),
)

CYCLE_COUNT: Final = _feeds.Feed(
    feed_id="mx1_cycle_count",
    vendor="DHL MX1",
    description="cycle count (conteos ciclicos)",
    aliases=("smarketing+mx1b2bcycle@sharkninja.com",),
    # No mail survives, so the record assumes DHL's domain. Routing
    # quarantines mail from another domain and names its sender.
    senders=("@dhl.com",),
    attachment_globs=("conteos+ciclicos*.xlsx",),
    file_format="xlsx",
    columns=_CYCLE_COUNT_COLUMNS,
    # One file, on 2025-12-01. No staleness: a stopped feed never alerts.
    max_hours_stale=None,
    cadence="once, on 2025-12-01",
    sheets=("conteos ciclicos",),
)

FEEDS: Final = (FEED, CYCLE_COUNT)
