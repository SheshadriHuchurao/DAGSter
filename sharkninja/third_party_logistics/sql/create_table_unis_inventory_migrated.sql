/***
 * A landing copy of the UNIS inventory report, columns in its order and
 * under the names `_unis_family.normalize_column_name` produces.
 *
 * Transcribed from `THIRD_PARTY_LOGISTICS.UNIS_INVENTORY`, which the
 * deprecated pipeline still writes, so the two can be compared row for row
 * during the parallel run. Every column is VARCHAR to match it; typing is
 * left to dbt, where a value that will not cast is dropped visibly rather
 * than failing the load.
 *
 * Delivered to `/Inventory` as
 * `shark_ninja_daily_inventory_report_<yyyy>-<mm>-<dd>_.xlsx`.
 */

CREATE TABLE IF NOT EXISTS unis_inventory_migrated (
    facility VARCHAR,
    customer VARCHAR,
    item VARCHAR,
    item_description VARCHAR,
    sn VARCHAR,
    lot_no VARCHAR,
    expiration_date VARCHAR,
    mfg_date VARCHAR,
    shelf_life_days VARCHAR,
    qty VARCHAR,
    unit VARCHAR,
    original_base_qty VARCHAR,
    conversion_qty VARCHAR,
    conversion_unit VARCHAR,
    total_weight VARCHAR,
    weight_unit VARCHAR,
    total_cft VARCHAR,
    status VARCHAR,
    good_type VARCHAR,
    item_status VARCHAR,
    lp VARCHAR,
    location VARCHAR,
    location_type VARCHAR,
    capacity_type VARCHAR,
    lpconfiguration VARCHAR,
    stack VARCHAR,
    title VARCHAR,
    receive_id VARCHAR,
    order_id VARCHAR,
    po_no VARCHAR,
    container_no VARCHAR,
    pallet_no VARCHAR,
    receive_date VARCHAR,
    pallets VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name VARCHAR NOT NULL
);
