"""Motivational's weekly DPP small-parcel invoice detail (MFALS), mailed
by QuickBox staff. Its per-building invoice PDFs are ignored."""

from typing import Final

from sharkninja.vendor_email import _feeds

_COLUMNS: Final = (
    _feeds.Column(
        "customer_zip", comment="PII: consumer address on D2C shipments"
    ),
    _feeds.Column("description"),
    _feeds.Column(
        "tracking_number",
        comment="PII: consumer parcel tracking number on D2C shipments",
    ),
    _feeds.Column("client_name"),
    _feeds.Column("resi", "FLOAT"),
    _feeds.Column("customer_country"),
    _feeds.Column("fsc", "FLOAT"),
    _feeds.Column(
        "customer_state", comment="PII: consumer address on D2C shipments"
    ),
    _feeds.Column("carrier"),
    _feeds.Column("billed_weight_lbs_", "FLOAT"),
    _feeds.Column(
        "customer_name", comment="PII: consumer name on D2C shipments"
    ),
    _feeds.Column(
        "customer_address_2", comment="PII: consumer address on D2C shipments"
    ),
    _feeds.Column("total_price", "FLOAT"),
    _feeds.Column("duties", "FLOAT"),
    _feeds.Column(
        "order_id", comment="PII: consumer order number on D2C shipments"
    ),
    _feeds.Column(
        "customer_city", comment="PII: consumer address on D2C shipments"
    ),
    _feeds.Column("zone", "NUMBER(38,0)"),
    _feeds.Column("service"),
    _feeds.Column("base_price", "FLOAT"),
    _feeds.Column("edas", "FLOAT"),
    _feeds.Column("service2", name="service_2"),
    _feeds.Column("taxes", "FLOAT"),
    _feeds.Column(
        "customer_address", comment="PII: consumer address on D2C shipments"
    ),
    _feeds.Column("das", "FLOAT"),
    _feeds.Column("location"),
    _feeds.Column("other", "FLOAT"),
    _feeds.Column("transaction_date"),
    _feeds.Column(
        "ponum",
        name="po_num",
        comment="PII: consumer order number on D2C shipments",
    ),
    _feeds.Column(
        "referencenum",
        "NUMBER(38,0)",
        name="reference_num",
        comment="PII: consumer order number on D2C shipments",
    ),
    _feeds.Column("actual_weight_lbs_"),
    _feeds.Column("length"),
    _feeds.Column("width"),
    _feeds.Column("height"),
)

FEED: Final = _feeds.Feed(
    feed_id="motivational_small_parcel_invoice",
    vendor="Motivational (QuickBox)",
    description="DPP small-parcel invoice detail",
    aliases=("smarketing+motivparcel@sharkninja.com",),
    # The QuickBox staff who send it. Anyone else is quarantined.
    senders=("bnissler@quickbox.com", "gcastaneda@quickbox.com"),
    attachment_globs=("* mfals_shark_ninja_*dpp_invoice_vshare*.xlsx",),
    file_format="xlsx",
    columns=_COLUMNS,
    # Weekly, by hand: p99 gap 326 h over the legacy table's last 120
    # days (237 h over the census).
    max_hours_stale=360,
    cadence="about once a week, by hand",
    sheets=("consol pld",),
    header_row=1,
    # Per-building invoice PDFs, such as `260830 Shark MNTN DPP Invoice ...`.
    ignored_globs=("* shark * invoice mf*.pdf",),
)

FEEDS: Final = (FEED,)
