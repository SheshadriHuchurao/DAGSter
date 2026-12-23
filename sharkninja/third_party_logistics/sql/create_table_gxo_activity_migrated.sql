/***
 * Every column the GXO activity report delivers, in the report's own
 * order, so this table stays a faithful landing copy of the CSV. The column
 * list comes from `THIRD_PARTY_LOGISTICS.GXO_ACTIVITY`, the table the
 * deprecated pipeline in SN-DATA/DAGSTER still writes, because these two
 * tables are compared row for row during the parallel run `_migrated` names.
 *
 * `container_id` IS NO LONGER THE NAME THE REPORT SENDS. GXO renamed
 * `Container_id` to `PO #` on 2026-03-27 - a rename in place, same column
 * count and position, every other column identical. This table keeps the
 * old name anyway, so that it mirrors `GXO_ACTIVITY` column for column and
 * that table's history can be loaded straight across with SQL;
 * `_constants.GXO_HEADER_RENAMES` maps the incoming `PO #` onto it.
 *
 * That mapping is the part that matters. The deprecated pipeline loads with
 * `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` and no column reconciliation, so
 * for about five months it has written NULL into `GXO_ACTIVITY.CONTAINER_ID`
 * and silently discarded what the 3PL actually sends. Keeping the name
 * without mapping the header would repeat that here exactly.
 *
 * Mapping them together does assert that the two names mean the same field.
 * That is a deliberate choice made for the backfill: it is what makes the
 * old `CONTAINER_ID` history continuous with the rows loaded here. The
 * MEMGXO twin needs no mapping, because its files stopped on 2025-02-17 and
 * still carry the old name.
 *
 * The names are snake cased where that table's are not, and this is forced
 * rather than chosen. `snowflake.Client._assemble_copy_into` joins the
 * target column names UNQUOTED, so a column named `ASN#` emits
 * invalid SQL; and `_normalize_column_name` only lowercases, so a spaced CSV
 * header would not match a snake cased table column and would load as NULL.
 * `_gxo_family.normalize_column_name` applies the same conversion to the CSV
 * header this table is loaded from, which is what keeps the two in step.
 *
 * The columns whose names this changes, old name to new:
 *   ASN# -> asn
 *   SEAL# -> seal
 *   WAREHOUSE CHANNEL -> warehouse_channel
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
CREATE TABLE IF NOT EXISTS gxo_activity_migrated (
    sort_key VARCHAR,
    transaction_date VARCHAR,
    mbi_transaction_type VARCHAR,
    mbi_description VARCHAR,
    item VARCHAR,
    item_description VARCHAR,
    supplier_code VARCHAR,
    supplier_name VARCHAR,
    qty_cartons VARCHAR,
    quantity VARCHAR,
    asn VARCHAR,
    bol_num_alpha VARCHAR,
    container_id VARCHAR,
    pro_num_alpha VARCHAR,
    seal VARCHAR,
    customer_po VARCHAR,
    load_num VARCHAR,
    route VARCHAR,
    warehouse VARCHAR,
    inventory_sts VARCHAR,
    mbi_inventory_sts VARCHAR,
    description VARCHAR,
    quantity_um VARCHAR,
    club VARCHAR,
    customer_name VARCHAR,
    warehouse_channel VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    file_name VARCHAR NOT NULL
);
