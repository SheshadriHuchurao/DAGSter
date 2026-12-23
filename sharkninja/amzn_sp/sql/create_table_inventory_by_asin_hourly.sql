CREATE TABLE IF NOT EXISTS inventory_by_asin_hourly (
    region CHAR(2) NOT NULL,
    country CHAR(2) NOT NULL,
    marketplace_id VARCHAR(15) NOT NULL,
    account VARCHAR(15) NOT NULL,
    asin CHAR(10) NOT NULL,
    start_time TIMESTAMP_TZ NOT NULL,
    end_time TIMESTAMP_TZ NOT NULL,
    highly_available_inventory INT NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (account, asin, start_time)
);
