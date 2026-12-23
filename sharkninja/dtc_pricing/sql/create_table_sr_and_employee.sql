CREATE TABLE IF NOT EXISTS sr_and_employee (
    site_sku VARCHAR(50) NOT NULL,
    country CHAR(2) NOT NULL,
    currency_code CHAR(3) NOT NULL,
    suggested_retail_price NUMBER(20, 2),
    employee_sale_price NUMBER(20, 2),
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (site_sku, country, _loaded_at)
);
