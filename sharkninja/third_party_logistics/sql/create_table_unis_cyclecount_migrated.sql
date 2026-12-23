/***
 * A landing copy of the UNIS cycle count workbook, columns in its order and
 * under the names `_unis_family.normalize_column_name` produces.
 *
 * Unlike the other `_migrated` tables this is not a copy of the deprecated
 * `THIRD_PARTY_LOGISTICS.UNIS_CYCLECOUNT`, so the two cannot be compared
 * row for row: that table's columns match none of the headers the workbook
 * sends and it loads with `MATCH_BY_COLUMN_NAME`, so 94% of its rows are
 * NULL in every column and there is no cycle count data there to compare
 * against.
 *
 * Delivered to `/CycleCount` as `comparisonReport_<yyyy>_<mm>_<dd>.xlsx`,
 * sheet `Sheet1`, and moved to `/Archive/CycleCount` once read.
 */

CREATE TABLE IF NOT EXISTS unis_cyclecount_migrated (
    task VARCHAR,
    ticket VARCHAR,
    location VARCHAR,
    status VARCHAR,
    count_type VARCHAR,
    type VARCHAR,
    adjustment_id VARCHAR,
    item VARCHAR,
    item_desc VARCHAR,
    count_qty VARCHAR,
    count_uom VARCHAR,
    system_qty VARCHAR,
    system_uom VARCHAR,
    item_diff_base_qty VARCHAR,
    item_diff_qty VARCHAR,
    item_diff_uom VARCHAR,
    is_empty_location VARCHAR,
    lp VARCHAR,
    title VARCHAR,
    goods_type VARCHAR,
    wh_title VARCHAR,
    created_time VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name VARCHAR NOT NULL
);
