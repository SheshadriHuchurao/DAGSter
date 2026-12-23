CREATE TABLE IF NOT EXISTS motivational_inventory_2 (
    merchant_id INT NOT NULL,
    pallet_tag INT NOT NULL,
    inbound_po VARCHAR(50) NOT NULL,
    item VARCHAR(50) NOT NULL,
    description VARCHAR,
    wms_status CHAR(10) NOT NULL,
    pallets INT NOT NULL,
    cartons INT NOT NULL,
    pieces INT NOT NULL,
    location CHAR(20) NOT NULL,
    aging INT NOT NULL,
    lot VARCHAR(100),
    date_code VARCHAR,
    expiry_date VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name CHAR(60) NOT NULL,
    PRIMARY KEY (_file_name, pallet_tag)
);
