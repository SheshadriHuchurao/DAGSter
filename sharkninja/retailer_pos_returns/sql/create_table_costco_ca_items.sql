CREATE TABLE IF NOT EXISTS costco_ca_items (
    notice_start_row_number INT NOT NULL,
    item_row_number INT NOT NULL,
    units_received INT NOT NULL,
    costco_item VARCHAR(255) NOT NULL,
    item_description VARCHAR(500) NOT NULL,
    net_cost DECIMAL(10, 2) NOT NULL,
    extended_cost DECIMAL(10, 2) NOT NULL,
    _file_name VARCHAR(500) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (_file_name, notice_start_row_number, item_row_number),
    FOREIGN KEY (_file_name, notice_start_row_number)
    REFERENCES costco_ca_deduction_notices (_file_name, start_row_number)
);
