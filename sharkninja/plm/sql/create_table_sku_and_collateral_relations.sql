CREATE TABLE IF NOT EXISTS sku_and_collateral_relations (
    sku_id CHAR(11) NOT NULL,
    sku_code VARCHAR(50) NOT NULL,
    oem VARCHAR(50),
    collateral_id VARCHAR(15) NOT NULL,
    collateral_weight VARCHAR(50),
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name CHAR(43) NOT NULL,
    PRIMARY KEY (sku_id, collateral_id, _file_name)
);
