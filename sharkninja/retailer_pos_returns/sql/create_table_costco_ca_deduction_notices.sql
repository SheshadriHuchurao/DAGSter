CREATE TABLE IF NOT EXISTS costco_ca_deduction_notices (
    start_row_number INT NOT NULL,
    pay_vendor VARCHAR(500) NOT NULL,
    deduction_number VARCHAR(500) NOT NULL,
    ra_number VARCHAR(500),
    date_shipped DATE NOT NULL,
    shipping_location VARCHAR(500) NOT NULL,
    _file_name VARCHAR(500) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (_file_name, start_row_number)
);
