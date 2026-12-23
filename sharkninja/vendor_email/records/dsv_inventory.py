"""DSV Ontario's inventory reports: daily activity, IC adjustments, WMS
inventory detail, and the cycle count that DSV staff send by hand."""

from typing import Final

from sharkninja.vendor_email import _feeds

# A whole address, so only DSV's WMS mailer can feed the three tables.
_WMS_SENDER: Final = "warehouse.prdd@dsv.com"

_ACTIVITY_COLUMNS: Final = (
    _feeds.Column("facility"),
    _feeds.Column("item"),
    _feeds.Column("qty", "NUMBER(38,0)"),
    _feeds.Column("transaction_type"),
    _feeds.Column("shipper"),
    _feeds.Column("inv_status"),
    _feeds.Column(
        "shipment_id", comment="PII: consumer order number on D2C shipments"
    ),
    _feeds.Column(
        "order_id", comment="PII: consumer order number on D2C shipments"
    ),
    _feeds.Column("activity_date"),
    _feeds.Column("po"),
    _feeds.Column("receipt_status"),
    _feeds.Column("reference"),
    _feeds.Column("rma"),
)
# Legacy columns from data rows read as headers. The backfill needs them.
_ACTIVITY_JUNK: Final = (
    ("dsvont", "VARCHAR"),
    ("_15042026", "NUMBER(38,0)"),
    ("_1091_ffj_300_c", "VARCHAR"),
    ("_79", "NUMBER(38,0)"),
    ("adjustment", "VARCHAR"),
    ("ok_1", "VARCHAR"),
    ("_20042026", "NUMBER(38,0)"),
    ("_4", "NUMBER(38,0)"),
    ("av", "VARCHAR"),
    ("receipt", "VARCHAR"),
    ("_15160631", "NUMBER(38,0)"),
    ("of_101_c", "VARCHAR"),
)

_ADJUSTMENT_COLUMNS: Final = (
    _feeds.Column("reason_code"),
    _feeds.Column("adjustment_note"),
    _feeds.Column("net_change_qty", "NUMBER(38,0)"),
    _feeds.Column("reason_code_description"),
    _feeds.Column("sku"),
    _feeds.Column("adjustment_date", "DATE"),
    _feeds.Column("bin_location"),
    _feeds.Column("comments_remarks"),
    _feeds.Column("comments_remarks_2"),
)
# Legacy columns from a banner read as a header. The backfill needs them.
_ADJUSTMENT_JUNK: Final = (
    (
        "rpwms_sendemail_dsv_wms_rp_02_cashrkon_20260415230543_"
        "sharkninja_report_csv_",
        "VARCHAR",
    ),
    (
        "rpwms_sendemail_dsv_wms_rp_02_cashrkon_20260415230556_"
        "sharkninja_report_csv_",
        "VARCHAR",
    ),
)

_DETAIL_COLUMNS: Final = (
    _feeds.Column("date", "DATE"),
    _feeds.Column("item_category"),
    _feeds.Column("item_subcategory"),
    _feeds.Column("item"),
    _feeds.Column("brand"),
    # The report says `|ITEM_TYPE`, a stray pipe in DSV's header.
    _feeds.Column("_item_type"),
    _feeds.Column("item_description"),
    _feeds.Column("inv_organization"),
    _feeds.Column("inv_status"),
    _feeds.Column("inv_description"),
    _feeds.Column("customer_name"),
    _feeds.Column("upc"),
    _feeds.Column("lpn_number"),
    _feeds.Column("inbound_po"),
    _feeds.Column("location_code"),
    _feeds.Column("max_volume", "NUMBER(38,0)"),
    _feeds.Column("lot_code"),
    _feeds.Column("velocity"),
    _feeds.Column("receipt_date", "DATE"),
    _feeds.Column("expiry_date"),
    _feeds.Column("date_code"),
    _feeds.Column("aging", "NUMBER(38,0)"),
    _feeds.Column("gtin_"),
    _feeds.Column("qty_on_hand", "NUMBER(38,0)"),
    _feeds.Column("cartons_on_hand", "NUMBER(38,0)"),
    _feeds.Column("pallets_on_hand", "NUMBER(38,0)"),
)

_CYCLE_COUNT_COLUMNS: Final = (
    _feeds.Column("counted_date"),
    _feeds.Column("wms_item"),
    _feeds.Column("oracle_item"),
    _feeds.Column("item_long_description"),
    _feeds.Column("velocity"),
    _feeds.Column("location"),
    _feeds.Column("inv_org"),
    _feeds.Column("quantity_system", "NUMBER(38,0)"),
    _feeds.Column("quantity_counted", "NUMBER(38,0)"),
    _feeds.Column("quantity_variance", "NUMBER(38,0)"),
    _feeds.Column("accuracy"),
    _feeds.Column("last_counted_date"),
)

INVENTORY_ACTIVITY: Final = _feeds.Feed(
    feed_id="dsv_inventory_activity",
    vendor="DSV Ontario",
    description="daily inventory activity",
    aliases=("smarketing+dsvinventoryactivity@sharkninja.com",),
    senders=(_WMS_SENDER,),
    attachment_globs=("cashrkon_camil*_daily_inventory_activity.csv",),
    file_format="csv",
    columns=(
        *_ACTIVITY_COLUMNS,
        *(
            _feeds.Column(
                name,
                sql_type,
                optional=True,
                comment="JUNK: data-as-header",
            )
            for name, sql_type in _ACTIVITY_JUNK
        ),
    ),
    # Once a day, every day, about 04:35 UTC: p99 gap 28.5 h over 37 days.
    max_hours_stale=36,
    cadence="once a day, every day",
    header_row=1,
)

IC_ADJUSTMENT: Final = _feeds.Feed(
    feed_id="dsv_ic_adjustment",
    vendor="DSV Ontario",
    description="daily IC adjustment report",
    aliases=("smarketing+dsvadjustment@sharkninja.com",),
    senders=(_WMS_SENDER,),
    attachment_globs=("cashrkon_camil*_daily_ic_adjustment_report.csv",),
    file_format="csv",
    columns=(
        *_ADJUSTMENT_COLUMNS,
        *(
            _feeds.Column(
                name,
                sql_type,
                optional=True,
                comment="JUNK: data-as-header",
            )
            for name, sql_type in _ADJUSTMENT_JUNK
        ),
    ),
    # Once a day, every day, often with no rows: p99 gap 28.1 h.
    max_hours_stale=36,
    cadence="once a day, every day",
    header_row=1,
)

INVENTORY_DETAIL: Final = _feeds.Feed(
    feed_id="dsv_inventory_detail",
    vendor="DSV Ontario",
    description="WMS inventory detail",
    aliases=("smarketing+dsvinventorydetail@sharkninja.com",),
    senders=(_WMS_SENDER,),
    attachment_globs=("cashrkon_wms_inv_rpt_*.csv",),
    file_format="csv",
    columns=_DETAIL_COLUMNS,
    # Once a day, every day: p99 gap 27.6 h.
    max_hours_stale=36,
    cadence="once a day, every day",
    header_row=1,
)

CYCLE_COUNT: Final = _feeds.Feed(
    feed_id="dsv_cycle_count",
    vendor="DSV Ontario",
    description="cycle count report",
    aliases=("smarketing+dsvdailycycle@sharkninja.com",),
    # The DSV staff who send it. Forwards from anyone else are quarantined.
    senders=("amar.ramchandani@ca.dsv.com", "pawanbir.kaur@dsv.com"),
    attachment_globs=("cashrkon_camil*_daily_cycle_count_report*.csv",),
    file_format="csv",
    columns=_CYCLE_COUNT_COLUMNS,
    # Sent by hand about weekly: p99 gap 167 h over the census.
    max_hours_stale=192,
    cadence="about once a week, by hand",
)

FEEDS: Final = (
    INVENTORY_ACTIVITY,
    IC_ADJUSTMENT,
    INVENTORY_DETAIL,
    CYCLE_COUNT,
)
