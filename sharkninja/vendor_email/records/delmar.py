"""Delmar's hand-sent container report for SharkNinja Mexico. The globs
take every file name Delmar has used."""

from typing import Final

from sharkninja.vendor_email import _feeds

_COLUMNS: Final = (
    _feeds.Column("appointment_date", "TIMESTAMP_TZ"),
    _feeds.Column("desceripcion", "VARCHAR", optional=True),
    _feeds.Column("customs_clearance_2", "TIMESTAMP_TZ", optional=True),
    _feeds.Column("load_port"),
    _feeds.Column("fiscal_traffic_light"),
    _feeds.Column("cb_inspection_date"),
    _feeds.Column("eta_wh"),
    _feeds.Column("_pedimento", "VARCHAR", optional=True),
    _feeds.Column("fecha_de_pago"),
    _feeds.Column("status", "VARCHAR", optional=True),
    _feeds.Column("naviera"),
    _feeds.Column("last_free_storage_day_", "TIMESTAMP_TZ", optional=True),
    _feeds.Column("peso", "VARCHAR", optional=True),
    _feeds.Column("container_"),
    _feeds.Column("bl_", "VARCHAR", optional=True),
    _feeds.Column("last_free_demurrage_day_", "VARCHAR", optional=True),
    _feeds.Column("proforma_sent_", "VARCHAR", optional=True),
    _feeds.Column("uva_receipt"),
    _feeds.Column("dias_vencidos_storages", "VARCHAR", optional=True),
    _feeds.Column("delmar_reference_"),
    _feeds.Column("unloading", "TIMESTAMP_TZ"),
    _feeds.Column("eta_update_", "TIMESTAMP_TZ", optional=True),
    _feeds.Column("terminal"),
    _feeds.Column("credit_release_", "VARCHAR", optional=True),
    _feeds.Column("empty_container_return_", "VARCHAR", optional=True),
    _feeds.Column("fa", "VARCHAR", optional=True),
    _feeds.Column("sku"),
    _feeds.Column("sello", "VARCHAR", optional=True),
    _feeds.Column("pedimento_"),
    _feeds.Column("status_"),
    _feeds.Column("last_free_storage_day", "TIMESTAMP_TZ"),
    _feeds.Column("eta_update", "TIMESTAMP_TZ"),
    _feeds.Column("bl"),
    _feeds.Column("proforma_sent", "TIMESTAMP_TZ"),
    _feeds.Column("credit_release", "TIMESTAMP_TZ"),
    _feeds.Column("customs_clearance", "TIMESTAMP_TZ"),
    _feeds.Column("delmar_reference", "VARCHAR", optional=True),
    _feeds.Column("columna_1", "VARCHAR", optional=True),
    _feeds.Column("storages_overdue_"),
    _feeds.Column("empty_container_return"),
    _feeds.Column("last_free_demurrage_day"),
)

FEED: Final = _feeds.Feed(
    feed_id="delmar_container_report",
    vendor="Delmar",
    description="container report",
    aliases=("smarketing+delmarmxlogis@sharkninja.com",),
    # Several Delmar staff send it by hand, so the domain is the gate.
    senders=("@delmarcargo.com",),
    attachment_globs=(
        # Staff reorder the words: `Container Delmar Report..xlsx`.
        "*container*report*.xlsx",
        "delmar contaner report*.xlsx",
        "delmar report*.xlsx",
    ),
    file_format="xlsx",
    columns=_COLUMNS,
    # By hand, weekdays, about twice a week: p99 gap 198 h over the
    # legacy table's last 120 days (105 h over the census).
    max_hours_stale=216,
    cadence="about twice a week, by hand",
    sheets=("data formulada",),
)

FEEDS: Final = (FEED,)
