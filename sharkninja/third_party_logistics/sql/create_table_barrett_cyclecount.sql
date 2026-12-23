/***
 * Every column the `CC Report` sheet carries, in the sheet's own order and
 * under its own (snake cased) names, so this table stays a faithful landing
 * copy of the sheet.
 *
 * `snowflake.Client.copy_file_into_table` maps the CSV's header to these
 * names rather than by position, so a column REORDERED in the workbook still
 * lands in the right place and needs no change here. The other two kinds of
 * drift do not fail the load - it only warns in the run log, and the run
 * succeeds:
 *   - a column ADDED to the sheet is ignored ("Extra columns in source file
 *     ... These columns will be ignored") and does not reach this table
 *     until it is declared below;
 *   - a column RENAMED at the source lands as all-NULL under its old name
 *     ("Missing columns in source file ... loaded as NULL"), and its new
 *     name is ignored as above. For the columns
 *     `stg_3pl__cycle_count_barrett` covers with `basic_column_health` that
 *     surfaces as a failing dbt test; for the rest, only as that warning.
 *
 * Tolerating drift rather than rejecting it is the same trade-off the
 * all-VARCHAR types below make: one unexpected header must not cost the
 * other 30 workbooks their load. Drift is caught after the fact instead of
 * by blocking the feed - by the `barrett_cyclecount_columns_are_declared`
 * asset check, which reports both kinds against this column list at WARN,
 * and by the dbt tests downstream.
 *
 * The source columns are all VARCHAR on purpose. This table is replaced from
 * a single CSV built out of every workbook in the folder, so a `COPY INTO`
 * that rejected one malformed cell would abort the load for all 31 of
 * them. Casting instead happens in
 * `stg_3pl__cycle_count_barrett`, where `TRY_TO_TIMESTAMP` and `TRY_CAST`
 * drop a bad value visibly and its row is counted by that model's tests.
 * `reporting_cost`, `accuracy` and `amount_variance` are empty in all 5,843
 * rows measured across the 31 conforming workbooks, so there is no observed
 * value to justify a numeric type for them either.
 *
 * `_raw_filename` and `_row_number` come from the CSV (see
 * `utils.read_excel_sheets`) and identify the workbook and the row within it
 * that each row came from; the combined CSV's own name could not. They are
 * this table's grain, hence the primary key - which Snowflake does not
 * enforce, and which is momentarily doubled between the copy and the
 * overwrite that follows it (see `overwrite_barrett_cyclecount.sql`).
 * `_loaded_at` is stamped by
 * `snowflake.Client.copy_file_into_table` and must stay last, because that
 * method appends its expression after the mapped source columns.
 */
CREATE TABLE IF NOT EXISTS barrett_cyclecount (
    counted_date VARCHAR,
    wms_item VARCHAR,
    oracle_item VARCHAR,
    item_long_description VARCHAR,
    velocity VARCHAR,
    location VARCHAR,
    inventory_organization VARCHAR,
    quantity_counted VARCHAR,
    quantity_system VARCHAR,
    quantity_variance VARCHAR,
    reporting_cost VARCHAR,
    accuracy VARCHAR,
    amount_variance VARCHAR,
    _raw_filename VARCHAR NOT NULL,
    _row_number INT NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (_raw_filename, _row_number)
);
