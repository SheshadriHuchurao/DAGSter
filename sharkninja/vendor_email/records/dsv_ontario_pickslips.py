"""DSV Ontario's (CASHRKON) B2B and D2C dropship pick lists, which replace
DSV_EXCELS.B_2_BPICKSLIP and D_2_CPICKSLIP."""

from typing import Final

from sharkninja.vendor_email import _feeds

# Whole addresses only, so no other DSV host can feed the tables.
SENDERS: Final[tuple[str, ...]] = ("warehouse.prdd@dsv.com",)

_B2B_COLUMNS: Final = (
    _feeds.Column("pickslip"),
    _feeds.Column("customer_scheduled_ship_date_", "DATE"),
    _feeds.Column("load_id"),
    _feeds.Column("total_pallets", "FLOAT"),
    _feeds.Column("pro"),
    _feeds.Column("carrier"),
    _feeds.Column("status"),
    _feeds.Column("original_total_cartons", "FLOAT"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("description"),
    _feeds.Column("ship_to_state"),
    _feeds.Column("customer"),
    _feeds.Column("customer_code"),
    _feeds.Column("current_appt_", "DATE"),
    _feeds.Column("bol"),
    _feeds.Column("total_cartons", "FLOAT"),
    _feeds.Column("routing_status"),
    _feeds.Column("routing_received_date_", "DATE"),
    # Sent as `SHIP_TO_ADDRESS1`. Fivetran split the name.
    _feeds.Column("ship_to_address1", name="ship_to_address_1"),
    _feeds.Column("original_appt", "DATE"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("reason_code_"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("item"),
    _feeds.Column("shipment_create_date_", "TIMESTAMP_NTZ"),
    _feeds.Column("customer_po"),
    _feeds.Column("departure_time_", "TIMESTAMP_NTZ"),
    _feeds.Column("original_total_unit", "NUMBER(38,0)"),
    _feeds.Column("trailer_id"),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("order_end_date_"),
)

B2B: Final = _feeds.Feed(
    feed_id="dsv_pickslip_b2b",
    vendor="DSV Ontario",
    description="B2B pick list",
    aliases=("smarketing+dsvb2bpickslip@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("cashrkon_b2b_pick_list_*.xls",),
    file_format="xls",
    columns=_B2B_COLUMNS,
    # Every ~2 h: p99 gap 4.5 h, longest 7.0 h over 38 days.
    max_hours_stale=12,
    cadence="about every two hours, every day",
    sheets=("xxsha0011 b2b pick slip",),
)

_D2C_COLUMNS: Final = (
    _feeds.Column("pickslip"),
    _feeds.Column("customer_scheduled_ship_date_", "DATE"),
    _feeds.Column("load_id"),
    _feeds.Column("total_pallets", "NUMBER(38,0)"),
    _feeds.Column("carrier"),
    _feeds.Column("status"),
    _feeds.Column("original_total_cartons", "FLOAT"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("description"),
    _feeds.Column(
        "ship_to_state", comment="PII: consumer address on D2C rows"
    ),
    _feeds.Column("customer", comment="PII: consumer name on D2C rows"),
    _feeds.Column(
        "tracking_numbers",
        comment="PII: consumer parcel tracking number on D2C rows",
    ),
    _feeds.Column("customer_code"),
    _feeds.Column("bol"),
    _feeds.Column("total_cartons", "FLOAT"),
    # Sent as `SHIP_TO_ADDRESS1`. Fivetran split the name.
    _feeds.Column(
        "ship_to_address1",
        name="ship_to_address_1",
        comment="PII: consumer address on D2C rows",
    ),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("ship_to_city", comment="PII: consumer address on D2C rows"),
    _feeds.Column("item"),
    _feeds.Column("shipment_create_date_", "TIMESTAMP_NTZ"),
    _feeds.Column(
        "customer_po", comment="PII: consumer order number on D2C rows"
    ),
    _feeds.Column("departure_time_", "TIMESTAMP_NTZ"),
    _feeds.Column("original_total_unit", "NUMBER(38,0)"),
    _feeds.Column("trailer_id"),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("order_end_date_"),
)

D2C: Final = _feeds.Feed(
    feed_id="dsv_pickslip_d2c",
    vendor="DSV Ontario",
    description="D2C dropship pick list",
    aliases=("smarketing+dsvd2cpickslip@sharkninja.com",),
    # The second address sends the list as a `.xlsx` workbook.
    # `header_maps.yml` maps its renamed headers.
    senders=(*SENDERS, "anuj.shah@dsv.com"),
    attachment_globs=(
        "cashrkon_d2c_dropship_pick_list_*.xls",
        "shrkon_d2c_dropship_pick_list_*.xlsx",
    ),
    file_format="xls",
    columns=_D2C_COLUMNS,
    # Only the `.xlsx` files carry rows: the old `.xls` files are empty.
    # The p99 gap is 61 h, a weekend. 96 h covers it.
    max_hours_stale=96,
    cadence="every few hours on weekdays, none at weekends",
    sheets=("xxsha0021 d2c pick slip", "export worksheet"),
    # The Amazon and Costco dropship orders come from the same sender with
    # the same columns. They are not D2C pick slips.
    foreign_globs=("*_ds_dropship_pick_list_*",),
    # Daily Amazon and Costco shipping logs beside the pick lists. Fivetran
    # never loaded them into this table.
    ignored_globs=(
        "cashrkon_amacds_dropship_shipping_log_*.csv",
        "cashrkon_coscds_dropship_shipping_log_*.csv",
    ),
)

FEEDS: Final = (
    B2B,
    D2C,
)
