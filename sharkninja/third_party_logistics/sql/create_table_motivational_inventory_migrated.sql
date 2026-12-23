/***
 * A landing copy of the Motivational inventory report, matching
 * `MOTIVATIONAL_INVENTORY` column for column so the two can be compared
 * during the parallel run. All VARCHAR; typing is left to dbt.
 *
 * Delivered to `/motivational/Inventory` as
 * `<merchant>-ClientInventory-<yyyymmdd>.csv`. Not the `.txt` pallet report
 * of the same name, which `create_table_motivational_inventory_2.sql` holds.
 *
 * `Group` is renamed `sku_group` because `group` is reserved. The report's
 * `Totals` row is kept, as the deprecated table keeps it.
 */
CREATE TABLE IF NOT EXISTS motivational_inventory_migrated (
    sku VARCHAR,
    sku_group VARCHAR,
    sku_desc VARCHAR,
    wms_system_av VARCHAR,
    wms_system_oh VARCHAR,
    wms_system_dm VARCHAR,
    committed VARCHAR,
    total VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name VARCHAR NOT NULL
);
