/***
 * Every column the GXO adjustment report delivers, in the report's own
 * order, so this table stays a faithful landing copy of the CSV. The column
 * list comes from `THIRD_PARTY_LOGISTICS.GXO_ADJUSTMENT`, the table the
 * deprecated pipeline in SN-DATA/DAGSTER still writes, because these two
 * tables are compared row for row during the parallel run `_migrated` names.
 *
 * `adjustment_reason_description` IS NO LONGER THE NAME THE REPORT SENDS.
 * GXO renamed `Adjustment Reason Description` to `Adjustment Description` on
 * 2025-07-24 - a rename in place, same column count and position, every
 * other column identical. This table keeps the old name anyway, so that it
 * mirrors `GXO_ADJUSTMENT` column for column and that table's history can be
 * loaded straight across with SQL; `_constants.GXO_HEADER_RENAMES` maps the
 * incoming `Adjustment Description` onto it.
 *
 * That mapping is the part that matters. The deprecated pipeline loads with
 * `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` and no column reconciliation, so
 * for about thirteen months it has written NULL into that table's
 * `ADJUSTMENT_REASON_DESCRIPTION` and silently discarded what the 3PL
 * actually sends. Keeping the name without mapping the header would repeat
 * that here exactly.
 *
 * The MEMGXO twin needs no mapping, because its files stopped on 2025-02-17
 * and still carry the old name.
 *
 * The names are snake cased where that table's are not, and this is forced
 * rather than chosen. `snowflake.Client._assemble_copy_into` joins the
 * target column names UNQUOTED, so a column named `ACTIVITY DATE TIME` emits
 * invalid SQL; and `_normalize_column_name` only lowercases, so a spaced CSV
 * header would not match a snake cased table column and would load as NULL.
 * `_gxo_family.normalize_column_name` applies the same conversion to the CSV
 * header this table is loaded from, which is what keeps the two in step.
 *
 * The columns whose names this changes, old name to new:
 *   ACTIVITY DATE TIME -> activity_date_time
 *   REFERENCE TYPE -> reference_type
 *   REASON CODE ID -> reason_code_id
 *   ADJUSTMENT REASON DESCRIPTION -> adjustment_reason_description
 *   BIN LOCATION -> bin_location
 *   NET CHANGE QTY -> net_change_qty
 *   PIX ENTRY REFERENCE TEXT -> pix_entry_reference_text
 *   PIX ENTRY SECONDARY REFERENCE TEXT -> pix_entry_secondary_reference_text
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
CREATE TABLE IF NOT EXISTS gxo_adjustment_migrated (
    activity_date_time VARCHAR,
    reference_type VARCHAR,
    reason_code_id VARCHAR,
    adjustment_reason_description VARCHAR,
    item VARCHAR,
    bin_location VARCHAR,
    net_change_qty VARCHAR,
    pix_entry_reference_text VARCHAR,
    pix_entry_secondary_reference_text VARCHAR,
    note1 VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    file_name VARCHAR NOT NULL
);
