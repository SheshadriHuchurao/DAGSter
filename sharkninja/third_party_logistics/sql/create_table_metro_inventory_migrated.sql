/***
 * The Metro inventory, column for column with `METRO_INVENTORY`. Both of the
 * report's header shapes are declared; a row leaves the other's columns NULL.
 */
CREATE TABLE IF NOT EXISTS metro_inventory_migrated (
    code VARCHAR,
    customer_name VARCHAR,
    invt_lev_1 VARCHAR,
    velocity_a_b_c VARCHAR,
    invt_lev_2 VARCHAR,
    item_des_1 VARCHAR,
    on_hand_qty VARCHAR,
    on_rcpt_qty VARCHAR,
    on_ord_qty VARCHAR,
    avail_qty VARCHAR,
    hold_code VARCHAR,
    hold_non_ship_qty VARCHAR,
    item_upc VARCHAR,
    loc_code VARCHAR,
    receipt_date VARCHAR,
    lot_code VARCHAR,
    expiry_date VARCHAR,
    facility VARCHAR,
    item VARCHAR,
    date_code VARCHAR,
    cartons VARCHAR,
    pallets VARCHAR,
    gtin VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name VARCHAR NOT NULL
);
