"""DSV's `xxshr0051` pick slip reports for Nueville, Tholen and Moussy,
which replace PICKSLIPS.NUEVILLE, THOLEN and MOUSSY."""

from typing import Final

from sharkninja.vendor_email import _feeds

# Nueville and Moussy come from several DSV hosts, so the domain is their
# sender. Tholen names whole addresses only.
SENDERS: Final[tuple[str, ...]] = ("@dsv.com",)

_NUEVILLE_COLUMNS: Final = (
    # The 2025 weekly .xlsx layout's columns: history only.
    _feeds.Column("total_pallets_shipped", optional=True),
    _feeds.Column("original_total_pallets", "NUMBER(38,0)"),
    _feeds.Column("total_pallets_picked", optional=True),
    _feeds.Column("routing_status"),
    _feeds.Column("small_parcel_tracking"),
    _feeds.Column("shipment_number"),
    _feeds.Column("item_description", optional=True),
    _feeds.Column("item"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("ship_to_address"),
    _feeds.Column("carrier"),
    _feeds.Column("customer_name"),
    _feeds.Column("status"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("customer_po"),
    _feeds.Column("trailer_id"),
    _feeds.Column("delivery_note_number"),
    _feeds.Column("qty_short_shipped", "NUMBER(38,0)", optional=True),
    _feeds.Column("ship_to_country"),
    _feeds.Column("reason_code"),
    _feeds.Column("total_units_picked", "NUMBER(38,0)", optional=True),
    _feeds.Column("total_cartons_shipped", optional=True),
    _feeds.Column("booking_reference"),
    _feeds.Column("total_cartons_picked", optional=True),
    _feeds.Column("shipment_create_date", "TIMESTAMP_TZ", optional=True),
    _feeds.Column("carrier_reference_number", "NUMBER(38,0)"),
    _feeds.Column("total_units_shipped", "NUMBER(38,0)", optional=True),
    _feeds.Column("column_4", "NUMBER(38,0)", optional=True),
    _feeds.Column("column_3", optional=True),
    _feeds.Column("column_2", optional=True),
    _feeds.Column("column_1", optional=True),
    _feeds.Column("appointment_request_date"),
    _feeds.Column("departure_date"),
    _feeds.Column("original_booking_collection_date"),
    _feeds.Column("current_booking_collection_date"),
    _feeds.Column("original_total_cartons", "FLOAT"),
    _feeds.Column("booking_window_end_date"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("qty_short", "NUMBER(38,0)"),
    _feeds.Column("item_desc"),
    _feeds.Column("total_cartons", "FLOAT"),
    _feeds.Column("total_pallets", "NUMBER(38,0)"),
    _feeds.Column("shipment_creation_date"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("booking_window_start_date"),
    _feeds.Column("driver_arrival"),
)

# Only the Nanteuil contact may send these names. His `fr.dsv.com`
# sub-domain is not covered by `@dsv.com`.
_NANTEUIL_SENDERS: Final = ("david.laurent@fr.dsv.com",)
_NANTEUIL_GLOBS: Final = (
    "output*.xls",
    "nanteuil pick slip report*.csv",
    "output*.csv",
)

NUEVILLE: Final = _feeds.Feed(
    feed_id="nueville_pickslip",
    vendor="Nueville",
    description="pick slip report",
    aliases=("smarketing+nuevillepick@sharkninja.com",),
    senders=(*SENDERS, *_NANTEUIL_SENDERS),
    attachment_globs=(
        "neuville pick slip report&*.xls",
        "nanteuil pick slip report&*.xls",
        *_NANTEUIL_GLOBS,
    ),
    file_format="xls",
    extra_formats=("csv",),
    sender_globs=tuple((glob, _NANTEUIL_SENDERS) for glob in _NANTEUIL_GLOBS),
    # His `Output.csv` of 2026-12-15 is pipe-separated, as Tholen's is.
    delimiter="|",
    columns=_NUEVILLE_COLUMNS,
    # Only `Output` files carry rows: the old hosts send empty reports.
    # The p99 gap is 62 h, a weekend. 96 h covers it.
    max_hours_stale=96,
    cadence="once or twice each weekday, none at weekends",
    sheets=("xxshr0051 pick slip report",),
)

_THOLEN_COLUMNS: Final = (
    # The 2025 weekly .xlsx layout's columns: history only.
    _feeds.Column("total_pallets_shipped", optional=True),
    _feeds.Column("original_total_pallets", "NUMBER(38,0)"),
    _feeds.Column("total_pallets_picked", optional=True),
    _feeds.Column("routing_status"),
    _feeds.Column("small_parcel_tracking"),
    _feeds.Column("shipment_number"),
    _feeds.Column("item_description", optional=True),
    _feeds.Column("item"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("ship_to_address"),
    _feeds.Column("carrier"),
    _feeds.Column("customer_name"),
    _feeds.Column("status"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("customer_po"),
    _feeds.Column("trailer_id"),
    _feeds.Column("delivery_note_number"),
    _feeds.Column("qty_short_shipped", "NUMBER(38,0)", optional=True),
    _feeds.Column("ship_to_country"),
    _feeds.Column("reason_code"),
    _feeds.Column("total_units_picked", "NUMBER(38,0)", optional=True),
    _feeds.Column("total_cartons_shipped", optional=True),
    _feeds.Column("booking_reference"),
    _feeds.Column("total_cartons_picked", optional=True),
    _feeds.Column("shipment_create_date", "TIMESTAMP_TZ", optional=True),
    _feeds.Column("total_units_shipped", "NUMBER(38,0)", optional=True),
    _feeds.Column("carrier_reference_number"),
    _feeds.Column("column_2", optional=True),
    _feeds.Column("departure_date"),
    _feeds.Column("original_booking_collection_date"),
    _feeds.Column("current_booking_collection_date"),
    _feeds.Column("original_total_cartons", "FLOAT"),
    _feeds.Column("booking_window_end_date"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("qty_short", "NUMBER(38,0)"),
    _feeds.Column("appointment_request_date"),
    _feeds.Column("item_desc"),
    _feeds.Column("total_cartons", "NUMBER(38,0)"),
    _feeds.Column("total_pallets", "NUMBER(38,0)"),
    _feeds.Column("shipment_creation_date"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("driver_arrival"),
    _feeds.Column("booking_window_start_date"),
)

_THOLEN_CSV_SENDERS: Final = (
    "nl.sha.cs.sn.tho.out@dsv.com",
    "yolanda.esquinas@dsv.com",
)
_THOLEN_CSV_GLOB: Final = "pick slip report *.csv"

THOLEN: Final = _feeds.Feed(
    feed_id="tholen_pickslip",
    vendor="Tholen",
    description="pick slip report",
    aliases=("smarketing+tholenpick@sharkninja.com",),
    # The Tholen warehouse and its report mailer send the same report, so
    # they share one feed. The mailer and the staff send a pipe-separated CSV.
    senders=("warehouse.prdp@dsv.com", *_THOLEN_CSV_SENDERS),
    attachment_globs=("tholen pick slip report&*.xls", _THOLEN_CSV_GLOB),
    file_format="xls",
    extra_formats=("csv",),
    # Only the two CSV senders can send the generic CSV name.
    sender_globs=((_THOLEN_CSV_GLOB, _THOLEN_CSV_SENDERS),),
    # Only the CSV uses this.
    delimiter="|",
    columns=_THOLEN_COLUMNS,
    # The old .xls host stopped on 2026-11-30. The CSV senders sent 6 files
    # from 12-08 to 12-11: p99 gap 41 h. 96 h covers a weekend with no alert.
    max_hours_stale=96,
    cadence="a few times each weekday, none at weekends",
    sheets=("xxshr0051 pick slip report",),
)

_MOUSSY_COLUMNS: Final = (
    # The 2025 weekly .xlsx layout's columns: history only.
    _feeds.Column("total_pallets_shipped", optional=True),
    _feeds.Column("original_total_pallets", "NUMBER(38,0)"),
    _feeds.Column("total_pallets_picked", optional=True),
    _feeds.Column("routing_status"),
    _feeds.Column("small_parcel_tracking"),
    _feeds.Column("shipment_number"),
    _feeds.Column("item_description", optional=True),
    _feeds.Column("item"),
    _feeds.Column("original_total_units", "NUMBER(38,0)"),
    _feeds.Column("ship_to_address"),
    _feeds.Column("carrier"),
    _feeds.Column("customer_name"),
    _feeds.Column("status"),
    _feeds.Column("ship_to_city"),
    _feeds.Column("customer_po"),
    _feeds.Column("trailer_id"),
    _feeds.Column("delivery_note_number"),
    _feeds.Column("qty_short_shipped", "NUMBER(38,0)", optional=True),
    _feeds.Column("ship_to_country"),
    _feeds.Column("reason_code"),
    _feeds.Column("total_units_picked", "NUMBER(38,0)", optional=True),
    _feeds.Column("total_cartons_shipped", optional=True),
    _feeds.Column("booking_reference"),
    _feeds.Column("total_cartons_picked", optional=True),
    _feeds.Column("shipment_create_date", "TIMESTAMP_TZ", optional=True),
    _feeds.Column("total_units_shipped", "NUMBER(38,0)", optional=True),
    _feeds.Column("carrier_reference_number"),
    _feeds.Column("appointment_request_date"),
    _feeds.Column("departure_date"),
    _feeds.Column("original_booking_collection_date"),
    _feeds.Column("current_booking_collection_date"),
    _feeds.Column("original_total_cartons", "FLOAT"),
    _feeds.Column("total_value", "FLOAT"),
    _feeds.Column("original_total_value", "FLOAT"),
    _feeds.Column("qty_short", "NUMBER(38,0)"),
    _feeds.Column("item_desc"),
    _feeds.Column("total_cartons", "FLOAT"),
    _feeds.Column("total_pallets", "NUMBER(38,0)"),
    _feeds.Column("shipment_creation_date"),
    _feeds.Column("total_units", "NUMBER(38,0)"),
    _feeds.Column("booking_window_end_date"),
    _feeds.Column("driver_arrival"),
    _feeds.Column("booking_window_start_date"),
)

MOUSSY: Final = _feeds.Feed(
    feed_id="moussy_pickslip",
    vendor="Moussy",
    description="pick slip report",
    aliases=("smarketing+moussypick@sharkninja.com",),
    senders=SENDERS,
    attachment_globs=("moussy pick slip report&*.xls",),
    file_format="xls",
    columns=_MOUSSY_COLUMNS,
    # ~36 a day from three DSV addresses: p99 gap 2.1 h, longest 3.7 h over 38
    # days.
    max_hours_stale=6,
    cadence="three copies about every two hours, every day",
    sheets=("xxshr0051 pick slip report",),
)

FEEDS: Final = (
    NUEVILLE,
    THOLEN,
    MOUSSY,
)
