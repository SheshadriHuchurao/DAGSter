/***
 * The Metro retail cycle count, column for column with
 * `METRO_RTL_CYCLECOUNT`.
 * The `$` columns end in `_dollars`, or `Discrepancy $` would clash.
 */
CREATE TABLE IF NOT EXISTS metro_rtl_cyclecount_migrated (
    item VARCHAR,
    location VARCHAR,
    whs VARCHAR,
    date VARCHAR,
    book_qty VARCHAR,
    count VARCHAR,
    discrepancy VARCHAR,
    mbi_qty VARCHAR,
    mbi_disc VARCHAR,
    unit_dollars VARCHAR,
    discrepancy_dollars VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name VARCHAR NOT NULL
);
