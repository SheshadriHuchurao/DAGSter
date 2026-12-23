/***
 * A landing copy of the Motivational cycle count report, matching
 * `MOTIVATIONAL_CYCLECOUNT` column for column so the two can be compared
 * during the parallel run. All VARCHAR; typing is left to dbt.
 *
 * Delivered to `/motivational/CycleCount` as
 * `<merchant>_cycle_counts_<yyyymmdd>_<hhmm>.csv`.
 */
CREATE TABLE IF NOT EXISTS motivational_cyclecount_migrated (
    count_day VARCHAR,
    sku VARCHAR,
    velocity VARCHAR,
    location_name VARCHAR,
    system_count VARCHAR,
    user_count VARCHAR,
    count_variance VARCHAR,
    user_name VARCHAR,
    timezone VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name VARCHAR NOT NULL
);
