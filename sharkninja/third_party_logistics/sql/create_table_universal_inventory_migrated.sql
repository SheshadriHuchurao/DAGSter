/***
 * A landing copy of the Universal inventory report, matching
 * `UNIVERSAL_INVENTORY` column for column so the two can be compared during
 * the parallel run. All VARCHAR; typing is left to dbt.
 *
 * Delivered to `/Universal` as `EPAutoReport_<yyyymmddhhmmss>.csv`.
 */
CREATE TABLE IF NOT EXISTS universal_inventory_migrated (
    ep_item_no VARCHAR,
    gtin VARCHAR,
    upc_code VARCHAR,
    ep_date_code VARCHAR,
    warehouse VARCHAR,
    sub_model VARCHAR,
    uw_item_no VARCHAR,
    description VARCHAR,
    total_units VARCHAR,
    available VARCHAR,
    damaged VARCHAR,
    defective VARCHAR,
    hold VARCHAR,
    rework_staged VARCHAR,
    rework VARCHAR,
    rework_final VARCHAR,
    staged VARCHAR,
    full_pallets VARCHAR,
    total_cases VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name VARCHAR NOT NULL
);
