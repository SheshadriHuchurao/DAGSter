CREATE TABLE IF NOT EXISTS traffic_by_asin_daily (
    date DATE NOT NULL,
    region CHAR(2) NOT NULL,
    country CHAR(2) NOT NULL,
    marketplace_id VARCHAR(15) NOT NULL,
    account VARCHAR(15) NOT NULL,
    asin CHAR(10) NOT NULL,
    glance_views INT NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (date, account, asin)
);
