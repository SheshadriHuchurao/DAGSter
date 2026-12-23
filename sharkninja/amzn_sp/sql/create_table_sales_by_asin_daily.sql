CREATE TABLE IF NOT EXISTS sales_by_asin_daily (
    date DATE NOT NULL,
    region CHAR(2) NOT NULL,
    country CHAR(2) NOT NULL,
    marketplace_id VARCHAR(15) NOT NULL,
    account VARCHAR(15) NOT NULL,
    distributor_view VARCHAR(13) NOT NULL,
    asin CHAR(10) NOT NULL,
    customer_returns INT NOT NULL,
    ordered_units INT,
    shipped_units INT NOT NULL,
    ordered_revenue DECIMAL(10, 2),
    shipped_cogs DECIMAL(10, 2) NOT NULL,
    shipped_revenue DECIMAL(10, 2) NOT NULL,
    currency_code CHAR(3) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (date, account, distributor_view, asin)
);
