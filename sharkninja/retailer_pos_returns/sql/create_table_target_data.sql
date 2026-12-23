CREATE TABLE IF NOT EXISTS target_data (
    date DATE NOT NULL,
    manufacturing_style VARCHAR(500),
    barcode_upc VARCHAR(500) NOT NULL,
    dpci VARCHAR(500),
    item_description VARCHAR(500),
    return_units_guest_returns INT NOT NULL,
    return_dollars_guest_returns INT NOT NULL,
    sales_units INT NOT NULL,
    sales_dollars INT NOT NULL,
    _file_name VARCHAR(500) NOT NULL,
    _source_row_number INT NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (_file_name, _source_row_number)
);
