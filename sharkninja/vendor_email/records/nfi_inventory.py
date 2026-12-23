"""NFI 607 and 220 daily inventory, 607's daily cycle count and its
two-hourly pick slip. One message carries both sites' cycle counts."""

from typing import Final

from sharkninja.vendor_email import _feeds

# A whole address, so only NFI's reporting platform can feed the tables.
_SENDERS: Final = ("sci2022@nfiindustries.com",)
# Both cycle count reports are on every message, addressed to both.
_CYCLE_COUNT_ALIASES: Final = (
    "smarketing+nfiolicycle@sharkninja.com",
    "smarketing+nfiontariocycle@sharkninja.com",
)

_607_INVENTORY_COLUMNS: Final = (
    _feeds.Column("customer_inventory_status"),
    _feeds.Column("consume_priority_date_cpd_"),
    _feeds.Column("manufacturing_date", "TIMESTAMP_TZ"),
    _feeds.Column("summary_lpn_volume_", "FLOAT"),
    _feeds.Column("aging", "NUMBER(38,0)"),
    _feeds.Column("partial_pallet_y_n_"),
    _feeds.Column("asn_ship_date"),
    _feeds.Column("summary_allocated_qty_", "NUMBER(38,0)"),
    _feeds.Column("asn_ship_from"),
    _feeds.Column("putaway_zone"),
    _feeds.Column("loc_class"),
    _feeds.Column("receipt_date"),
    _feeds.Column("sku_barcode"),
    _feeds.Column("display_location"),
    _feeds.Column("barcode_location"),
    _feeds.Column("weight", "FLOAT"),
    _feeds.Column("location_size_type"),
    _feeds.Column("olpn_status_description", name="o_lpn_status_description"),
    _feeds.Column("sku_description"),
    _feeds.Column("purchase_order_"),
    _feeds.Column("volume", "FLOAT"),
    _feeds.Column("lock_code"),
    _feeds.Column("olpn_status", "NUMBER(38,0)", name="o_lpn_status"),
    _feeds.Column("expiration_date", "TIMESTAMP_TZ"),
    _feeds.Column("ilpn_status", "NUMBER(38,0)", name="i_lpn_status"),
    _feeds.Column("lpn"),
    _feeds.Column("summary_lpn_weight_", "FLOAT"),
    _feeds.Column("allocatable"),
    _feeds.Column("locked"),
    _feeds.Column("lpn_rcvd_date"),
    _feeds.Column("asn"),
    _feeds.Column("item_standard_plt_qty", "NUMBER(38,0)"),
    _feeds.Column("ptwy_type"),
    _feeds.Column("onhand_qty_unit", "NUMBER(38,0)", name="on_hand_qty_unit"),
    _feeds.Column("summary_on_hand_qty_", "NUMBER(38,0)"),
    _feeds.Column("ilpn_status_description", name="i_lpn_status_description"),
    _feeds.Column("sku"),
    _feeds.Column("allocated_qty_unit", "NUMBER(38,0)"),
    _feeds.Column("country_of_origin"),
    _feeds.Column("date_code"),
    _feeds.Column("on_hand_qty_cs", "FLOAT"),
    _feeds.Column("product_type"),
    _feeds.Column("allocated_qty_cs", "FLOAT"),
)

_220_INVENTORY_COLUMNS: Final = (
    _feeds.Column("customer_inventory_status"),
    _feeds.Column("consume_priority_date_cpd_"),
    _feeds.Column("date_code"),
    _feeds.Column("manufacturing_date", "TIMESTAMP_TZ"),
    _feeds.Column("summary_lpn_volume_", "FLOAT"),
    _feeds.Column("aging", "NUMBER(38,0)"),
    _feeds.Column("partial_pallet_y_n_"),
    _feeds.Column("asn_ship_date"),
    _feeds.Column("summary_allocated_qty_", "NUMBER(38,0)"),
    _feeds.Column("asn_ship_from"),
    _feeds.Column("putaway_zone"),
    _feeds.Column("loc_class"),
    _feeds.Column("receipt_date"),
    _feeds.Column("sku_barcode"),
    _feeds.Column("display_location"),
    _feeds.Column("barcode_location"),
    _feeds.Column("weight", "FLOAT"),
    _feeds.Column("location_size_type"),
    _feeds.Column("olpn_status_description", name="o_lpn_status_description"),
    _feeds.Column("sku_description"),
    _feeds.Column("purchase_order_", "NUMBER(38,0)"),
    _feeds.Column("volume", "FLOAT"),
    _feeds.Column("lock_code"),
    _feeds.Column("olpn_status", "NUMBER(38,0)", name="o_lpn_status"),
    _feeds.Column("ilpn_status", "NUMBER(38,0)", name="i_lpn_status"),
    _feeds.Column("lpn"),
    _feeds.Column("summary_lpn_weight_", "FLOAT"),
    _feeds.Column("allocatable"),
    _feeds.Column("locked"),
    _feeds.Column("lpn_rcvd_date"),
    _feeds.Column("asn"),
    _feeds.Column("item_standard_plt_qty", "NUMBER(38,0)"),
    _feeds.Column("ptwy_type"),
    _feeds.Column("onhand_qty_unit", "NUMBER(38,0)", name="on_hand_qty_unit"),
    _feeds.Column("summary_on_hand_qty_", "NUMBER(38,0)"),
    _feeds.Column("ilpn_status_description", name="i_lpn_status_description"),
    _feeds.Column("sku"),
    _feeds.Column("allocated_qty_unit", "NUMBER(38,0)"),
    _feeds.Column("country_of_origin"),
    _feeds.Column("on_hand_qty_cs", "FLOAT"),
    _feeds.Column("product_type"),
    _feeds.Column("expiration_date"),
    _feeds.Column("allocated_qty_cs", "FLOAT"),
)

_CYCLE_COUNT_COLUMNS: Final = (
    _feeds.Column("count_id", "NUMBER(38,0)"),
    _feeds.Column("user", "NUMBER(38,0)"),
    _feeds.Column("total_abs_ea_variance", "NUMBER(38,0)"),
    _feeds.Column("total_actual_case_nbr_", "NUMBER(38,0)"),
    _feeds.Column("lpns", "NUMBER(38,0)"),
    _feeds.Column("count_date", "TIMESTAMP_TZ"),
    _feeds.Column("ea_variance", "NUMBER(38,0)"),
    _feeds.Column("item"),
    _feeds.Column("total_abs_case_variance", "NUMBER(38,0)"),
    _feeds.Column("expected_ea", "NUMBER(38,0)"),
    _feeds.Column("total_case_variance_", "NUMBER(38,0)"),
    _feeds.Column("expected_cases", "NUMBER(38,0)"),
    _feeds.Column("total_expected_invn_qty_", "NUMBER(38,0)"),
    _feeds.Column("total_actual_invn_qty_", "NUMBER(38,0)"),
    _feeds.Column("locn_brcd"),
    _feeds.Column("total_ea_variance_", "NUMBER(38,0)"),
    _feeds.Column("actual_ea", "NUMBER(38,0)"),
    _feeds.Column("case_variance", "NUMBER(38,0)"),
    _feeds.Column("total_expected_case_nbr_", "NUMBER(38,0)"),
)

INVENTORY_607: Final = _feeds.Feed(
    feed_id="nfi_607_inventory",
    vendor="NFI Olive Branch (607)",
    description="inventory by location",
    aliases=("smarketing+nfioliint@sharkninja.com",),
    senders=_SENDERS,
    attachment_globs=(
        "report view of wm-shk-inv* inventory by location(607*.xlsx",
    ),
    file_format="xlsx",
    columns=_607_INVENTORY_COLUMNS,
    # Once a day, every day, about 05:07 UTC: p99 gap 24.1 h.
    max_hours_stale=36,
    cadence="once a day, every day",
    sheets=("page",),
    # The other site's reports share these columns.
    foreign_globs=("*shrk220*", "*(220*"),
)

INVENTORY_220: Final = _feeds.Feed(
    feed_id="nfi_220_inventory",
    vendor="NFI Ontario (220)",
    description="inventory by location",
    aliases=("smarketing+nficaint@sharkninja.com",),
    senders=_SENDERS,
    attachment_globs=(
        "report view of wm-shk-inv* inventory by location (shrk220*.xlsx",
    ),
    file_format="xlsx",
    columns=_220_INVENTORY_COLUMNS,
    # Once a day, every day, about 05:03 UTC: p99 gap 24.0 h.
    max_hours_stale=36,
    cadence="once a day, every day",
    sheets=("page",),
    foreign_globs=("*shrk607*", "*(607*"),
)

CYCLE_COUNT_607: Final = _feeds.Feed(
    feed_id="nfi_607_cycle_count",
    vendor="NFI Olive Branch (607)",
    description="cycle count detail report",
    aliases=_CYCLE_COUNT_ALIASES,
    senders=_SENDERS,
    # A person's forward is quarantined. INV116 is named in full, so one
    # name cannot match both sites' patterns. Validation refuses overlap.
    attachment_globs=(
        "report view of wm-shk-inv116 cycle count detail report(607*.xlsx",
    ),
    # Site 220 closed, and its report holds only a header. Its exact name:
    # a wildcard could match a 607 name.
    ignored_globs=(
        "report view of wm-shk-inv116 cycle count detail report "
        "(shrk220 - 1am est).xlsx",
    ),
    file_format="xlsx",
    columns=_CYCLE_COUNT_COLUMNS,
    # Once a day, every day, about 05:03 UTC: p99 gap 24.1 h.
    max_hours_stale=36,
    cadence="once a day, every day",
    sheets=("page",),
    foreign_globs=("*shrk220*", "*(220*"),
)

# Ontario (220) closed, so its pick slip report is not a feed.

_607_PICKSLIP_COLUMNS: Final = (
    _feeds.Column("original_total_value"),
    _feeds.Column("total_value"),
    _feeds.Column("load_id"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("routing_status"),
    _feeds.Column("description"),
    _feeds.Column("customer_scheduled_ship_date", "DATE"),
    _feeds.Column("shipment_create_date", "TIMESTAMP_NTZ"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("routing_received_date", "TIMESTAMP_NTZ"),
    _feeds.Column("pickslip"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("customer_code"),
    _feeds.Column("departure_time", "TIMESTAMP_NTZ"),
    _feeds.Column("customer_po"),
    _feeds.Column("item"),
    # Fivetran split a trailing digit off the name.
    _feeds.Column("ship_to_address1", name="ship_to_address_1"),
    _feeds.Column("order_end_date", "DATE"),
    _feeds.Column("ship_to_state"),
    _feeds.Column("carrier"),
    _feeds.Column("event_id", "NUMBER(38,0)"),
    _feeds.Column("total_pallets", "FLOAT"),
    _feeds.Column("trailer_id"),
    _feeds.Column("current_appt"),
    _feeds.Column("bol"),
    _feeds.Column("customer"),
    _feeds.Column("status"),
    _feeds.Column("pro"),
    # Only older layouts carried these: none is filled in the 60 days to
    # 2026-10-16.
    _feeds.Column("on_hand_qty", "NUMBER(38,0)", optional=True),
    _feeds.Column("wm_allocated_qty", "NUMBER(38,0)", optional=True),
    _feeds.Column("cases", "NUMBER(38,0)", optional=True),
    _feeds.Column("batch_nbr", optional=True),
    _feeds.Column("case_size_type", optional=True),
    _feeds.Column("pallets", "NUMBER(38,0)", optional=True),
    _feeds.Column("available", "NUMBER(38,0)", optional=True),
    _feeds.Column("item_name1", optional=True, name="item_name_1"),
    _feeds.Column("item_name", optional=True),
    _feeds.Column("lpns", "NUMBER(38,0)", optional=True),
    _feeds.Column("unallocatableqty", "NUMBER(38,0)", optional=True),
    _feeds.Column("original_appt"),
    _feeds.Column("original_total_cartons", "FLOAT"),
    _feeds.Column("total_cartons", "FLOAT"),
    # Empty in every delivery of the last 60 days.
    _feeds.Column("reason_code", optional=True),
    _feeds.Column("appointment_note"),
)

PICKSLIP_607: Final = _feeds.Feed(
    feed_id="nfi_607_pickslip",
    vendor="NFI Olive Branch (607)",
    description="B2B pick slip report",
    # NFI sends it to the bare mailbox, not an alias, so its sender
    # routes it. Mail to the other NFI aliases still routes by alias.
    aliases=(),
    # The second address sends the report as a workbook. `header_maps.yml`
    # maps its renamed headers.
    senders=(*_SENDERS, "soulaymane.bah@nfiindustries.com"),
    # NFI rewords the name around the report code and site, so only
    # those two are matched.
    attachment_globs=(
        "report view of wm-shk-out110 pickslip report*607*.csv",
        "wm-shk-out110_pickslip_report_*.xlsx",
    ),
    file_format="csv",
    extra_formats=("xlsx",),
    sheets=("pickslip report",),
    # NFI sends the CSV tab-separated, in UTF-16, under a `.csv` name.
    delimiter="\t",
    columns=_607_PICKSLIP_COLUMNS,
    # Fivetran gaps: p99 2.0 h, longest 4.2 h.
    max_hours_stale=8,
    cadence="every two hours, every day",
    foreign_globs=("*shrk220*", "*(220*"),
)

FEEDS: Final = (
    INVENTORY_607,
    INVENTORY_220,
    CYCLE_COUNT_607,
    PICKSLIP_607,
)
