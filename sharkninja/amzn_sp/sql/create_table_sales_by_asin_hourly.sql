CREATE TABLE IF NOT EXISTS sales_by_asin_hourly (
    region CHAR(2) NOT NULL,
    country CHAR(2) NOT NULL,
    marketplace_id VARCHAR(15) NOT NULL,
    account VARCHAR(15) NOT NULL,
    asin CHAR(10) NOT NULL,
    currency_code CHAR(3) NOT NULL,
    start_time TIMESTAMP_TZ NOT NULL,
    end_time TIMESTAMP_TZ NOT NULL,
    ordered_units INT NOT NULL,
    ordered_revenue NUMERIC(20, 2) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (account, asin, start_time)
);
