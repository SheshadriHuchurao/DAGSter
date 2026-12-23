CREATE TABLE IF NOT EXISTS unis_inventory_2 (
    facility VARCHAR NOT NULL,
    customer VARCHAR NOT NULL,
    item VARCHAR NOT NULL,
    item_description VARCHAR,
    sn VARCHAR,
    lot_number VARCHAR,
    expiration_date VARCHAR,
    mfg_date VARCHAR,
    shelf_life_days VARCHAR,
    qty INT NOT NULL,
    unit VARCHAR NOT NULL,
    original_base_qty INT,
    conversion_qty INT NOT NULL,
    conversion_unit VARCHAR,
    total_weight FLOAT NOT NULL,
    weight_unit VARCHAR NOT NULL,
    total_cft FLOAT NOT NULL,
    status VARCHAR NOT NULL,
    good_type VARCHAR NOT NULL,
    item_status VARCHAR NOT NULL,
    lp VARCHAR NOT NULL,
    location VARCHAR,
    location_type VARCHAR,
    capacity_type VARCHAR,
    lp_configuration VARCHAR,
    stack VARCHAR,
    title VARCHAR,
    receive_id VARCHAR,
    order_id VARCHAR,
    po_number VARCHAR,
    container_number VARCHAR,
    pallet_number VARCHAR,
    receive_date TIMESTAMP_NTZ NOT NULL,
    number_of_pallets INT,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name CHAR(60) NOT NULL
    /***
     * There is not a valid primary key for this table. The file
     * `shark_ninja_daily_inventory_report_2025-08-04_.xlsx` contains duplicate
     * rows.
     */
);
