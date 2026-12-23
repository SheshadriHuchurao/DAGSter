/***
 * A landing copy of the Universal cycle count report, matching
 * `UNIVERSAL_CYCLECOUNT` column for column so the two can be compared during
 * the parallel run. All VARCHAR; typing is left to dbt.
 *
 * Delivered to `/Universal/CycleCount` as
 * `SN Cycle counts <mm.dd.yyyy>-<mm.dd.yyyy>-<hh>-<mm>.csv`. `Variance$`
 * lands as `variance`.
 */
CREATE TABLE IF NOT EXISTS universal_cyclecount_migrated (
    mbi_item VARCHAR,
    item_no VARCHAR,
    item_description VARCHAR,
    velocity VARCHAR,
    location VARCHAR,
    counted_date_time VARCHAR,
    created_date_time VARCHAR,
    whs VARCHAR,
    counted_quantity VARCHAR,
    system_quantity VARCHAR,
    variance_quantity VARCHAR,
    reporting_cost VARCHAR,
    variance VARCHAR,
    accuracy VARCHAR,
    previous_count_date VARCHAR,
    total_counts_ytd VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name VARCHAR NOT NULL
);
