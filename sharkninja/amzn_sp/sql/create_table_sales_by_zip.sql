CREATE TABLE IF NOT EXISTS sales_by_zip (
    date DATE NOT NULL,
    region CHAR(2) NOT NULL,
    country CHAR(2) NOT NULL,
    marketplace_id VARCHAR(15) NOT NULL,
    account VARCHAR(15) NOT NULL,
    distributor_view VARCHAR(13) NOT NULL,
    asin CHAR(10) NOT NULL,
    ship_to_zip_code VARCHAR(50) NOT NULL,
    shipped_units INT NOT NULL,
    shipped_cogs DECIMAL(10, 2) NOT NULL,
    shipped_revenue DECIMAL(10, 2) NOT NULL,
    currency_code CHAR(3) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (date, account, distributor_view, asin, ship_to_zip_code)
);
