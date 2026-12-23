/***
 * Every column the MEMGXO cyclecount report delivers, in the report's own
 * order, so this table stays a faithful landing copy of the CSV. The column
 * list is transcribed from `THIRD_PARTY_LOGISTICS.MEMGXO_CYCLECOUNT`, the table
 * the deprecated pipeline in SN-DATA/DAGSTER still writes, because these two
 * tables are compared row for row during the parallel run `_migrated` names.
 *
 * The names are snake cased where that table's are not, and this is forced
 * rather than chosen. `snowflake.Client._assemble_copy_into` joins the
 * target column names UNQUOTED, so a column named `LOCATION ID` emits
 * invalid SQL; and `_normalize_column_name` only lowercases, so a spaced CSV
 * header would not match a snake cased table column and would load as NULL.
 * `_gxo_family.normalize_column_name` applies the same conversion to the CSV
 * header this table is loaded from, which is what keeps the two in step.
 *
 * The columns whose names this changes, old name to new:
 *   LOCATION ID -> location_id
 *   ITEM ID -> item_id
 *   COUNT QUANTITY -> count_quantity
 *   SYSTEM QUANTITY -> system_quantity
 *
 * `Client.copy_file_into_table` maps that header to these names rather than
 * by position, so a column reordered at the source still lands in the right
 * place. The other two kinds of drift do not fail the load - it warns in the
 * run log and the run succeeds: a column ADDED to the report is ignored until
 * it is declared here, and a column RENAMED at the source lands as all-NULL
 * under its old name. Tolerating drift is the same trade-off the all-VARCHAR
 * types below make: one unexpected header must not cost the report its load.
 *
 * The source columns are all VARCHAR on purpose, and so are the old table's
 * - every one of its business columns is `TEXT(16777216)`. A `COPY INTO`
 * that rejected one malformed cell would abort the whole delivery, and the
 * deprecated pipeline tolerated malformed rows too
 * (`error_on_column_count_mismatch=false`). Casting belongs downstream in
 * dbt, where a bad value can be dropped visibly and counted by a test.
 *
 * There is no row number and no primary key. These tables mirror the
 * deprecated ones column for column and those have neither, so adding one
 * here would break the comparison the `_migrated` name exists for.
 *
 * `_loaded_at` and `file_name` are stamped by
 * `snowflake.Client.copy_file_into_table` and must stay last, in this order,
 * because that method appends their expressions after the mapped source
 * columns in the order it meets them here. `_loaded_at` carries the
 * underscore that `AGENTS.md` requires of every table; `file_name` keeps the
 * deprecated tables' spelling, so a backfill can select straight across.
 */
CREATE TABLE IF NOT EXISTS memgxo_cyclecount_migrated (
    company VARCHAR,
    location_id VARCHAR,
    item_id VARCHAR,
    create_date_time VARCHAR,
    counted_date_time VARCHAR,
    count_quantity VARCHAR,
    system_quantity VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    file_name VARCHAR NOT NULL
);
